//! FSEvents can block in both watch and unwatch while fseventsd is busy.
//! Cover registration with a temporary metadata comparison. Only the worker
//! touches native handles, and neither worker owns the store or event sink.

use super::{project_for_resource_path, Events};
use notify::{Event, EventHandler, EventKind};
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use walkdir::WalkDir;

const INTERVAL: Duration = Duration::from_millis(500);

type Stamp = (u64, u64, i64, i64, u64);

fn stamp(meta: &std::fs::Metadata) -> Stamp {
    (
        meta.dev(),
        meta.ino(),
        meta.ctime(),
        meta.ctime_nsec(),
        meta.len(),
    )
}

// Native callbacks can start before watch() returns, or arrive long after
// the last scan. Merge both sources until handoff. Suppress a delayed echo
// only if the observed file identity still matches that exact scan.
#[derive(Default)]
struct Handoff {
    live: bool,
    pending: BTreeSet<PathBuf>,
    scanned: BTreeMap<PathBuf, Option<Stamp>>,
}

#[derive(Clone)]
pub(super) struct Native {
    events: Events,
    handoff: Arc<Mutex<Handoff>>,
}

impl Native {
    fn new(events: Events) -> Self {
        Self {
            events,
            handoff: Arc::default(),
        }
    }

    fn publish(
        &self,
        mut changed: BTreeSet<PathBuf>,
        current: &BTreeMap<PathBuf, Stamp>,
        bound: bool,
    ) {
        let mut state = self.handoff.lock().unwrap();
        for path in &changed {
            state
                .scanned
                .insert(path.clone(), current.get(path).copied());
        }
        // A callback for a path already reported by an earlier scan may
        // arrive in this batch. A newer edit always survives this check.
        for path in std::mem::take(&mut state.pending) {
            if !state.echo(&path) {
                changed.insert(path);
            }
        }
        state.live = bound;
        if !changed.is_empty() {
            let mut event = Event::new(EventKind::Any);
            event.paths.extend(changed);
            let _ = self.events.send(Ok(event));
        }
    }
}

impl Handoff {
    fn echo(&mut self, path: &Path) -> bool {
        let Some(previous) = self.scanned.remove(path) else {
            return false;
        };
        match std::fs::symlink_metadata(path) {
            Ok(meta) => previous == Some(stamp(&meta)),
            Err(e) => e.kind() == std::io::ErrorKind::NotFound && previous.is_none(),
        }
    }
}

impl EventHandler for Native {
    fn handle_event(&mut self, mut event: notify::Result<Event>) {
        if let Ok(event) = &mut event {
            let mut state = self.handoff.lock().unwrap();
            if !state.live {
                state.pending.extend(event.paths.drain(..));
                return;
            }
            event.paths.retain(|path| !state.echo(path));
            if event.paths.is_empty() {
                return;
            }
        }
        let _ = self.events.send(event);
    }
}

pub struct Registration {
    _stop: mpsc::Sender<()>,
}

impl Registration {
    pub(super) fn start<W: 'static>(
        root: &Path,
        events: Events,
        register: impl Fn(&Path, Native) -> Result<W, String> + Send + 'static,
    ) -> Result<Self, String> {
        // Remember namespace names so removing a whole namespace before
        // the first background scan is observable too. Never traverse the
        // contents of a project on the startup thread.
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let namespaces = resources(root, 2).map(|(path, _)| path).collect();
        let (stop, stopped) = mpsc::channel();
        let (ready, pending) = mpsc::channel();
        let dir = root.to_owned();
        let source = Native::new(events);
        let tx = source.clone();
        std::thread::Builder::new()
            .name("bamboo-project-watch".into())
            .spawn(move || loop {
                match register(&dir, tx.clone()) {
                    Ok(_watcher) => {
                        if ready.send(()).is_ok() {
                            let _ = stopped.recv();
                        }
                        return;
                    }
                    Err(error) => {
                        tracing::warn!(%error, "Project watch unavailable, reconciling resources");
                        if stopped.recv_timeout(Duration::from_secs(30))
                            != Err(mpsc::RecvTimeoutError::Timeout)
                        {
                            return;
                        }
                    }
                }
            })
            .map_err(|e| e.to_string())?;

        let dir = root.to_owned();
        std::thread::Builder::new()
            .name("bamboo-project-catch-up".into())
            .spawn(move || reconcile(&dir, source, pending, since, namespaces))
            .map_err(|e| e.to_string())?;
        Ok(Self { _stop: stop })
    }
}

fn resources(root: &Path, depth: usize) -> impl Iterator<Item = (PathBuf, std::fs::Metadata)> + '_ {
    WalkDir::new(root)
        .follow_root_links(false)
        .max_depth(depth)
        .into_iter()
        .filter_entry(move |entry| {
            entry.depth() < 2 || project_for_resource_path(root, entry.path()).is_some()
        })
        .filter_map(|entry| {
            let entry = entry.ok()?;
            if entry.depth() < 2 {
                return None;
            }
            let metadata = std::fs::symlink_metadata(entry.path()).ok()?;
            Some((entry.into_path(), metadata))
        })
}

fn reconcile(
    root: &Path,
    source: Native,
    ready: mpsc::Receiver<()>,
    since: Duration,
    mut namespaces: BTreeSet<PathBuf>,
) {
    let mut previous = None::<BTreeMap<_, _>>;
    loop {
        // Always compare once *after* registration so an edit between the
        // last scan and the native subscription cannot fall into a gap.
        let bound = match ready.recv_timeout(INTERVAL) {
            Ok(()) => true,
            Err(mpsc::RecvTimeoutError::Timeout) => false,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        };
        if source.events.is_closed() {
            return;
        }
        let mut changed = BTreeSet::new();
        let mut current = BTreeMap::new();
        for (path, meta) in resources(root, usize::MAX) {
            if source.events.is_closed() {
                return;
            }
            let ctime = (meta.ctime(), meta.ctime_nsec());
            let stamp = stamp(&meta);
            // ctime includes atomic replacements, including files whose
            // mtime was preserved. A deletion changes its parent directory.
            let updated = match &previous {
                Some(old) => old.get(&path) != Some(&stamp),
                None => ctime >= (since.as_secs() as i64, since.subsec_nanos() as i64),
            };
            if updated {
                changed.insert(path.clone());
            }
            current.insert(path, stamp);
        }
        if let Some(old) = previous {
            changed.extend(old.into_keys().filter(|p| !current.contains_key(p)));
        } else {
            changed.extend(
                std::mem::take(&mut namespaces)
                    .into_iter()
                    .filter(|p| !current.contains_key(p)),
            );
        }
        source.publish(changed, &current, bound);
        if bound {
            return;
        }
        previous = Some(current);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_state::project_watcher::ProjectResourceWatcher;
    use bamboo_engine::events::AccountEventSink;
    use bamboo_projects::ProjectStore;
    use std::sync::Arc;

    const DEADLINE: Duration = Duration::from_secs(5);

    struct Handle(mpsc::Sender<()>);
    impl Drop for Handle {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    #[tokio::test]
    async fn stalled_registration_allows_resource_updates_and_shutdown() {
        let temp = tempfile::tempdir().unwrap();
        let store = Arc::new(ProjectStore::open(temp.path()).unwrap());
        let project = store.create("Project", None).unwrap();
        let home = store.paths().project_home(&project.id);
        let settings = home.join("settings.json");
        std::fs::write(&settings, "{}").unwrap();
        let sink = AccountEventSink::new(temp.path().join("events")).unwrap();
        let mut updates = sink.subscribe();
        let (started, entered) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let (closed, dropped) = mpsc::channel();
        let watcher = ProjectResourceWatcher::with_source(
            store.clone(),
            sink,
            Duration::from_millis(20),
            |root, events| {
                Registration::start(root, events, move |_, _| {
                    started.send(()).unwrap();
                    gate.recv_timeout(DEADLINE * 3).unwrap();
                    Ok(Handle(closed.clone()))
                })
            },
        )
        .unwrap();
        entered.recv_timeout(DEADLINE).unwrap();
        // Entire namespace removed before the first fallback scan.
        std::fs::remove_file(settings).unwrap();
        tokio::time::timeout(DEADLINE, updates.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            store.get(&project.id).unwrap().resource_revision,
            project.resource_revision + 1
        );
        let commands = home.join("commands");
        std::fs::create_dir_all(&commands).unwrap();
        std::fs::write(commands.join("example.md"), "one").unwrap();
        tokio::time::timeout(DEADLINE, updates.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            store.get(&project.id).unwrap().resource_revision,
            project.resource_revision + 2
        );

        drop(watcher);
        release.send(()).unwrap();
        dropped.recv_timeout(DEADLINE).unwrap();
    }

    #[test]
    fn overlapping_native_events_and_scans_publish_once_without_hiding_a_later_edit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(&path, "first").unwrap();
        let current = BTreeMap::from([(path.clone(), stamp(&path.metadata().unwrap()))]);
        let event = || Ok(Event::new(EventKind::Any).add_path(path.clone()));
        for early in [true, false] {
            let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let mut source = Native::new(events);
            if early {
                source.handle_event(event());
            }
            source.publish(BTreeSet::from([path.clone()]), &current, true);
            if !early {
                source.handle_event(event());
            }
            assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path.clone()]);
            assert!(rx.try_recv().is_err());
        }
        let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut source = Native::new(events);
        source.publish(BTreeSet::from([path.clone()]), &current, true);
        rx.try_recv().unwrap().unwrap();
        std::fs::write(&path, "second").unwrap();
        source.handle_event(event());
        assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path]);
    }

    #[test]
    fn handoff_compares_the_last_gap_and_ignores_unrelated_paths() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let home = root.join("project-1");
        let path = home.join("settings.json");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(&path, "old").unwrap();
        let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (send, ready) = mpsc::channel();
        let namespaces = resources(root, 2).map(|(p, _)| p).collect();
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::write(home.join("project.json"), "ignore").unwrap();
        std::fs::create_dir_all(home.join("state")).unwrap();
        std::fs::write(home.join("state/cache"), "ignore").unwrap();
        send.send(()).unwrap();
        reconcile(root, Native::new(events), ready, since, namespaces);
        assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path]);
        assert!(rx.try_recv().is_err());
    }
}
