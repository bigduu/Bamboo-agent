//! FSEvents can block in both watch and unwatch while fseventsd is busy.
//! Cover registration with a snapshot, then check a bounded slice per tick.
//! Only the registration worker touches native handles. Neither worker owns
//! the store or event sink.

use super::{project_for_resource_path, Events};
use notify::{Event, EventHandler, EventKind};
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use walkdir::WalkDir;

const INTERVAL: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stamp {
    // A name seen at registration whose metadata is not yet readable.
    Namespace((i64, i64)),
    Observed {
        identity: (u64, u64),
        ctime: (i64, i64),
        len: u64,
    },
}

fn stamp(meta: &std::fs::Metadata) -> Stamp {
    Stamp::Observed {
        identity: (meta.dev(), meta.ino()),
        ctime: (meta.ctime(), meta.ctime_nsec()),
        len: meta.len(),
    }
}

impl Stamp {
    fn changed(self, old: Option<Self>, ignore_child_edits: bool) -> bool {
        match (old, self) {
            (Some(Self::Namespace(since)), Self::Observed { ctime, .. }) => ctime >= since,
            (
                Some(Self::Observed {
                    identity: before, ..
                }),
                Self::Observed { identity, .. },
            ) if ignore_child_edits => before != identity,
            _ => old != Some(self),
        }
    }
}

// Native callbacks can start before watch() returns, or arrive long after
// the last scan. Merge both sources until handoff. Suppress a delayed echo
// only if the observed file identity still matches that exact scan.
#[derive(Default)]
struct Handoff {
    live: bool,
    observations: Live,
    pending: BTreeSet<PathBuf>,
    scanned: BTreeMap<PathBuf, Option<Stamp>>,
}

#[derive(Clone)]
pub(super) struct Native {
    root: PathBuf,
    events: Events,
    handoff: Arc<Mutex<Handoff>>,
}

impl Native {
    fn new(root: &Path, events: Events) -> Self {
        Self {
            root: root.to_owned(),
            events,
            handoff: Arc::default(),
        }
    }

    // A callback or a path left over at the end of a sweep need not be
    // reachable by our non-link-following walk anymore. In particular,
    // symlink_metadata alone follows links in the parent components.
    fn recheck(&self, path: &Path) -> std::io::Result<std::fs::Metadata> {
        use std::io::ErrorKind::NotFound;
        let relative = path.strip_prefix(&self.root).map_err(|_| NotFound)?;
        let mut parent = self.root.clone();
        for component in relative.components() {
            if !matches!(component, std::path::Component::Normal(_))
                || !std::fs::symlink_metadata(&parent)?.is_dir()
            {
                return Err(NotFound.into());
            }
            parent.push(component);
        }
        std::fs::symlink_metadata(path)
    }

    fn publish(
        &self,
        mut changed: BTreeSet<PathBuf>,
        current: &mut BTreeMap<PathBuf, Stamp>,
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
            if !state.echo(self, &path) {
                changed.insert(path);
            }
        }
        if bound {
            state.scanned.clear();
            let mut live = Live {
                remaining: std::mem::take(current),
                ..Default::default()
            };
            for path in &changed {
                if project_for_resource_path(&self.root, path).is_some() {
                    live.observe(path, self.recheck(path));
                }
            }
            state.observations = live;
            state.live = true;
        }
        if !changed.is_empty() {
            let mut event = Event::new(EventKind::Any);
            event.paths.extend(changed);
            let _ = self.events.send(Ok(event));
        }
    }
}

impl Handoff {
    fn echo(&mut self, source: &Native, path: &Path) -> bool {
        let Some(previous) = self.scanned.remove(path) else {
            return false;
        };
        match source.recheck(path) {
            Ok(meta) => previous == Some(stamp(&meta)),
            Err(e) => e.kind() == std::io::ErrorKind::NotFound && previous.is_none(),
        }
    }
}

// Share one observation per resource between FSEvents and a paced walk.
// Moving entries between generations leaves only possible removals to check
// at the end of the walk. No full snapshot copy or unbounded set difference.
#[derive(Default)]
struct Live {
    remaining: BTreeMap<PathBuf, Stamp>,
    visited: BTreeMap<PathBuf, Stamp>,
}

impl Live {
    // Only a sweep advances its cursor. In particular, a delayed echo must
    // not defer discovery of a subsequent deletion until the next pass.
    fn visit(&mut self, path: &Path, meta: std::io::Result<std::fs::Metadata>) -> bool {
        let changed = self.observe(path, meta);
        if let Some((path, stamp)) = self.remaining.remove_entry(path) {
            self.visited.insert(path, stamp);
        }
        changed
    }

    fn observe(&mut self, path: &Path, meta: std::io::Result<std::fs::Metadata>) -> bool {
        let entries = if self.visited.contains_key(path) {
            &mut self.visited
        } else {
            &mut self.remaining
        };
        let meta = match meta {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return entries.remove(path).is_some();
            }
            // Preserve the previous observation across transient errors.
            Err(_) => return false,
        };
        let now = stamp(&meta);
        let old = entries.insert(path.to_owned(), now);
        // Creating a file also changes its directory's ctime. Count the
        // child once, while still noticing directory replacement/removal.
        now.changed(old, meta.is_dir())
    }
}

// Bound work even for large artifact directories and unrelated files.
// Resume the same iterator on the next tick, including during deletion checks.
const STEPS_PER_TICK: usize = 64;

struct Sweep {
    entries: walkdir::IntoIter,
    finished_walk: bool,
}

impl Sweep {
    fn new(root: &Path) -> Self {
        Self {
            entries: WalkDir::new(root).follow_root_links(false).into_iter(),
            finished_walk: false,
        }
    }

    fn tick(&mut self, source: &Native) {
        let mut event = Event::new(EventKind::Any);
        for _ in 0..STEPS_PER_TICK {
            let path = if self.finished_walk {
                let mut state = source.handoff.lock().unwrap();
                let live = &mut state.observations;
                let Some(path) = live.remaining.keys().next().cloned() else {
                    live.remaining = std::mem::take(&mut live.visited);
                    *self = Self::new(&source.root);
                    break;
                };
                path
            } else {
                let Some(entry) = self.entries.next() else {
                    self.finished_walk = true;
                    continue;
                };
                let Ok(entry) = entry else { continue };
                if entry.depth() < 2 {
                    continue;
                }
                if project_for_resource_path(&source.root, entry.path()).is_none() {
                    if entry.file_type().is_dir() {
                        self.entries.skip_current_dir();
                    }
                    continue;
                }
                entry.into_path()
            };
            // Re-read under the same lock as the callback, so an older
            // directory entry can never overwrite a newer observation.
            let mut state = source.handoff.lock().unwrap();
            let meta = if self.finished_walk {
                source.recheck(&path)
            } else {
                std::fs::symlink_metadata(&path)
            };
            if state.observations.visit(&path, meta) {
                event.paths.push(path);
            }
        }
        if !event.paths.is_empty() {
            let _ = source.events.send(Ok(event));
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
            event.paths.retain(|path| {
                let live = &mut state.observations;
                if project_for_resource_path(&self.root, path).is_none()
                    || !live.observe(path, self.recheck(path))
                {
                    return false;
                }
                // FSEvents can report only the child of a newly created
                // namespace. Its parents are part of this same notification.
                for parent in path.ancestors().skip(1) {
                    if live.remaining.contains_key(parent)
                        || live.visited.contains_key(parent)
                        || project_for_resource_path(&self.root, parent).is_none()
                    {
                        break;
                    }
                    live.observe(parent, self.recheck(parent));
                }
                true
            });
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
        let namespaces = resource_paths(root, 2).collect();
        let (stop, stopped) = mpsc::channel();
        let (ready, pending) = mpsc::channel();
        let dir = root.to_owned();
        let source = Native::new(root, events);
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
            .spawn(move || {
                reconcile(&dir, &source, &pending, since, namespaces);
                let mut sweep = Sweep::new(&dir);
                while pending.recv_timeout(INTERVAL) == Err(mpsc::RecvTimeoutError::Timeout)
                    && !source.events.is_closed()
                {
                    sweep.tick(&source);
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Self { _stop: stop })
    }
}

// Registration needs names only. Fetch file identity and change time only
// on the catch-up worker, which actually compares those values.
fn resource_paths(root: &Path, depth: usize) -> impl Iterator<Item = PathBuf> + '_ {
    resource_walk(root, depth).filter_map(Result::ok)
}

fn resource_walk(
    root: &Path,
    depth: usize,
) -> impl Iterator<Item = Result<PathBuf, walkdir::Error>> + '_ {
    WalkDir::new(root)
        .follow_root_links(false)
        .max_depth(depth)
        .into_iter()
        .filter_entry(move |entry| {
            entry.depth() < 2 || project_for_resource_path(root, entry.path()).is_some()
        })
        .filter(|entry| !matches!(entry, Ok(e) if e.depth() < 2))
        .map(|entry| entry.map(walkdir::DirEntry::into_path))
}

fn reconcile(
    root: &Path,
    source: &Native,
    ready: &mpsc::Receiver<()>,
    since: Duration,
    namespaces: BTreeSet<PathBuf>,
) {
    let initial = Stamp::Namespace((since.as_secs() as i64, since.subsec_nanos() as i64));
    let mut previous: BTreeMap<_, _> = namespaces.into_iter().map(|p| (p, initial)).collect();
    let mut first = true;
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
        let mut unreadable = BTreeSet::new();
        for entry in resource_walk(root, usize::MAX) {
            if source.events.is_closed() {
                return;
            }
            let path = match entry {
                Ok(path) => path,
                Err(error) => {
                    unreadable.insert(error.path().unwrap_or(root).to_owned());
                    continue;
                }
            };
            let old = previous.remove(&path);
            match std::fs::symlink_metadata(&path) {
                Ok(meta) => {
                    let now = stamp(&meta);
                    // The first scan uses ctime to include atomic replacements
                    // without publishing every file that predates registration.
                    if now.changed(old.or(first.then_some(initial)), false) {
                        changed.insert(path.clone());
                    }
                    current.insert(path, now);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if old.is_some() {
                        changed.insert(path);
                    }
                }
                Err(_) => {
                    if let Some(old) = old {
                        current.insert(path, old);
                    }
                }
            }
        }
        for (path, old) in previous {
            // A failed walk cannot confirm a deletion. Keep the observation
            // for the next scan or live sweep without following new symlinks.
            if !unreadable.is_empty() && path.ancestors().any(|p| unreadable.contains(p)) {
                current.insert(path, old);
            } else {
                changed.insert(path);
            }
        }
        source.publish(changed, &mut current, bound);
        if bound {
            return;
        }
        previous = current;
        first = false;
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
    async fn registered_watcher_recovers_without_a_callback_and_ignores_late_echoes() {
        let temp = tempfile::tempdir().unwrap();
        let store = Arc::new(ProjectStore::open(temp.path()).unwrap());
        let project = store.create("Project", None).unwrap();
        let home = store.paths().project_home(&project.id);
        let settings = home.join("settings.json");
        std::fs::write(&settings, "{}").unwrap();
        let sink = AccountEventSink::new(temp.path().join("events")).unwrap();
        let mut updates = sink.subscribe();
        let (started, entered) = mpsc::channel();
        let _watcher = ProjectResourceWatcher::with_source(
            store.clone(),
            sink,
            Duration::from_millis(120),
            |root, events| {
                Registration::start(root, events, move |_, native| {
                    started.send(native).unwrap();
                    Ok(())
                })
            },
        )
        .unwrap();
        let mut native = entered.recv_timeout(DEADLINE).unwrap();
        tokio::time::timeout(DEADLINE, async {
            while !native.handoff.lock().unwrap().live {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        std::fs::write(&settings, "updated").unwrap();
        tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await
            .expect("missing post-registration update")
            .unwrap();
        let echo = || Ok(Event::new(EventKind::Any).add_path(settings.clone()));
        native.handle_event(echo());
        native.handle_event(echo());
        assert!(tokio::time::timeout(INTERVAL * 2, updates.recv())
            .await
            .is_err());
        assert_eq!(
            store.get(&project.id).unwrap().resource_revision,
            project.resource_revision + 1
        );

        std::fs::write(&settings, "another edit").unwrap();
        native.handle_event(echo());
        tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(tokio::time::timeout(INTERVAL * 2, updates.recv())
            .await
            .is_err());
        assert_eq!(
            store.get(&project.id).unwrap().resource_revision,
            project.resource_revision + 2
        );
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
        let home = dir.path().join("project-1");
        std::fs::create_dir_all(&home).unwrap();
        let path = home.join("settings.json");
        std::fs::write(&path, "first").unwrap();
        let current = BTreeMap::from([(path.clone(), stamp(&path.metadata().unwrap()))]);
        let event = || Ok(Event::new(EventKind::Any).add_path(path.clone()));
        for early in [true, false] {
            let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let mut source = Native::new(dir.path(), events);
            if early {
                source.handle_event(event());
            }
            source.publish(BTreeSet::from([path.clone()]), &mut current.clone(), true);
            if !early {
                source.handle_event(event());
            }
            assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path.clone()]);
            assert!(rx.try_recv().is_err());
        }
        let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut source = Native::new(dir.path(), events);
        source.publish(BTreeSet::from([path.clone()]), &mut current.clone(), true);
        rx.try_recv().unwrap().unwrap();
        std::fs::write(&path, "second").unwrap();
        source.handle_event(event());
        assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path]);
    }

    #[test]
    fn native_child_then_sweep_reports_only_later_changes() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("project-1");
        let commands = home.join("commands");
        let path = commands.join("independent.md");
        let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut source = Native::new(dir.path(), events);
        source.publish(BTreeSet::new(), &mut BTreeMap::new(), true);
        let mut sweep = Sweep::new(dir.path());
        std::fs::create_dir_all(&commands).unwrap();
        std::fs::write(&path, "first").unwrap();
        let event = || Ok(Event::new(EventKind::Any).add_path(path.clone()));
        source.handle_event(event());
        assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path.clone()]);
        std::fs::write(home.join("project.json"), "ignore").unwrap();
        std::fs::write(commands.join("edit.tmp"), "ignore").unwrap();
        sweep.tick(&source);
        assert!(rx.try_recv().is_err());

        std::fs::write(&path, "replaced").unwrap();
        sweep.tick(&source);
        assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path.clone()]);
        source.handle_event(event());
        std::fs::remove_file(&path).unwrap();
        sweep.tick(&source);
        assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path.clone()]);
        source.handle_event(event());
        sweep.tick(&source);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn sweep_bounds_discovery_and_removals_and_resumes_across_ticks() {
        let dir = tempfile::tempdir().unwrap();
        let commands = dir.path().join("project-1/commands");
        std::fs::create_dir_all(&commands).unwrap();
        let count = STEPS_PER_TICK * 3;
        for i in 0..count {
            std::fs::write(commands.join(format!("{i}.md")), "test").unwrap();
        }
        let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let source = Native::new(dir.path(), events);
        source.publish(BTreeSet::new(), &mut BTreeMap::new(), true);
        let mut sweep = Sweep::new(dir.path());
        for deleting in [false, true] {
            if deleting {
                std::fs::remove_dir_all(&commands).unwrap();
            }
            let mut all = BTreeSet::new();
            for _ in 0..4 {
                sweep.tick(&source);
                if let Ok(event) = rx.try_recv() {
                    let paths = event.unwrap().paths;
                    assert!(paths.len() <= STEPS_PER_TICK);
                    for path in paths {
                        assert!(all.insert(path));
                    }
                }
                assert!(rx.try_recv().is_err());
            }
            assert_eq!(all.len(), count + 1);
        }
    }

    #[test]
    fn startup_records_namespaces_without_descending_into_them() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let home = root.join("project-1");
        let commands = home.join("commands");
        let nested = commands.join("nested");
        let settings = home.join("settings.json");
        let file = nested.join("example.md");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(&file, "content").unwrap();
        std::fs::write(&settings, "{}").unwrap();
        std::fs::create_dir_all(home.join("state")).unwrap();
        std::fs::write(home.join("state/ignored"), "ignored").unwrap();
        assert_eq!(
            resource_paths(root, 2).collect::<BTreeSet<_>>(),
            BTreeSet::from([commands.clone(), settings.clone()])
        );
        assert_eq!(
            resource_paths(root, usize::MAX).collect::<BTreeSet<_>>(),
            BTreeSet::from([commands, settings, nested, file])
        );
    }

    #[test]
    fn unreadable_namespace_survives_handoff_until_deletion_is_confirmed() {
        use std::os::unix::fs::PermissionsExt;

        for mode in [0o400, 0o300] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let home = root.join("project-1");
            let path = home.join("settings.json");
            std::fs::create_dir(&home).unwrap();
            std::fs::write(&path, "{}").unwrap();
            let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            let namespaces = resource_paths(root, 2).collect();
            // Deny either metadata lookup or directory listing at handoff.
            std::fs::set_permissions(&home, std::fs::Permissions::from_mode(mode)).unwrap();
            let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let source = Native::new(root, events);
            let (send, ready) = mpsc::channel();
            send.send(()).unwrap();
            reconcile(root, &source, &ready, since, namespaces);
            std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
            assert!(rx.try_recv().is_err());
            let mut sweep = Sweep::new(root);
            if mode == 0o300 {
                sweep.tick(&source);
                assert!(rx.try_recv().is_err());
            }
            std::fs::remove_file(&path).unwrap();
            sweep.tick(&source);
            assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path]);
            sweep.tick(&source);
            assert!(rx.try_recv().is_err());
        }
    }

    #[test]
    fn sweep_drops_a_namespace_when_its_project_becomes_a_symlink() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("projects");
        let home = root.join("project-1");
        let external = temp.path().join("external");
        let path = home.join("settings.json");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(&path, "{}").unwrap();
        let (events, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut source = Native::new(&root, events);
        let mut pending = BTreeMap::from([(path.clone(), Stamp::Namespace((0, 0)))]);
        source.publish(BTreeSet::new(), &mut pending, true);

        std::fs::rename(&home, &external).unwrap();
        std::os::unix::fs::symlink(&external, &home).unwrap();
        let mut sweep = Sweep::new(&root);
        sweep.tick(&source);
        assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path.clone()]);
        std::fs::write(external.join("settings.json"), "outside edit").unwrap();
        source.handle_event(Ok(Event::new(EventKind::Any).add_path(path)));
        sweep.tick(&source);
        assert!(rx.try_recv().is_err());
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
        let namespaces = resource_paths(root, 2).collect();
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::write(home.join("project.json"), "ignore").unwrap();
        std::fs::create_dir_all(home.join("state")).unwrap();
        std::fs::write(home.join("state/cache"), "ignore").unwrap();
        send.send(()).unwrap();
        reconcile(root, &Native::new(root, events), &ready, since, namespaces);
        assert_eq!(rx.try_recv().unwrap().unwrap().paths, vec![path]);
        assert!(rx.try_recv().is_err());
    }
}
