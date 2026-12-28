//! Reconcile the fixed configuration sources if macOS delays FSEvents.
//!
//! A metadata change is only a hint. The normal debounce, exact self-write
//! filter and section validators still decide what gets published.

use super::{collect_event_paths, normalize_path};
use notify::Event;
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Weak};
use std::time::{Duration, Instant};

const INTERVAL: Duration = Duration::from_millis(500);

// Native registration and teardown may both wait on fseventsd. One worker
// bounds outstanding OS calls across rapid restarts. Every live subscription
// keeps reconciliation running, even if native registration fails or stalls.
type Request = (PathBuf, Weak<NativeWatch>);
type Queue = mpsc::SyncSender<Option<Request>>;

pub(super) struct NativeWatch {
    events: mpsc::Sender<notify::Result<Event>>,
    queue: Queue,
}

impl NativeWatch {
    #[cfg(target_os = "macos")]
    pub(super) fn start(
        directory: &Path,
        events: mpsc::Sender<notify::Result<Event>>,
    ) -> super::ConfigStoreResult<Arc<Self>> {
        use notify::{RecursiveMode, Watcher};
        use std::sync::OnceLock;
        static QUEUE: OnceLock<Result<Queue, String>> = OnceLock::new();

        if !directory.metadata()?.is_dir() {
            return Err(std::io::Error::from(std::io::ErrorKind::NotADirectory).into());
        }
        let queue = QUEUE
            .get_or_init(|| {
                Self::worker(|directory, lease| {
                    let mut watcher = notify::recommended_watcher(move |event| {
                        if let Some(watch) = lease.upgrade() {
                            let _ = watch.events.send(event);
                        }
                    })?;
                    watcher.watch(&directory, RecursiveMode::NonRecursive)?;
                    Ok(watcher)
                })
                .map_err(|error| error.to_string())
            })
            .as_ref()
            .map_err(|error| notify::Error::generic(error))?;
        Ok(Self::subscribe(queue, directory, events))
    }

    #[cfg(all(test, target_os = "macos"))]
    pub(super) fn silent(events: mpsc::Sender<notify::Result<Event>>) -> Arc<Self> {
        Arc::new(Self {
            events,
            queue: mpsc::sync_channel(1).0,
        })
    }

    fn subscribe(
        queue: &Queue,
        directory: &Path,
        events: mpsc::Sender<notify::Result<Event>>,
    ) -> Arc<Self> {
        let lease = Arc::new(Self {
            events,
            queue: queue.clone(),
        });
        let request = (directory.to_owned(), Arc::downgrade(&lease));
        if queue.try_send(Some(request)).is_err() {
            tracing::warn!("configuration watcher busy, using periodic reconciliation");
        }
        lease
    }

    fn worker<W: 'static>(
        register: impl Fn(PathBuf, Weak<Self>) -> notify::Result<W> + Send + 'static,
    ) -> std::io::Result<Queue> {
        let (queue, requests) = mpsc::sync_channel::<Option<Request>>(32);
        std::thread::Builder::new()
            .name("bamboo-config-watch".into())
            .spawn(move || {
                let mut active: Vec<(Weak<Self>, W)> = Vec::new();
                for request in requests {
                    active.retain(|(lease, _)| lease.strong_count() != 0);
                    let Some((directory, lease)) = request else {
                        continue;
                    };
                    if lease.strong_count() == 0 {
                        continue;
                    }
                    match register(directory, lease.clone()) {
                        Ok(watcher) => active.push((lease, watcher)),
                        Err(error) => tracing::warn!(
                            %error, "configuration watch failed, using periodic reconciliation"
                        ),
                    }
                }
            })?;
        Ok(queue)
    }
}

impl Drop for NativeWatch {
    fn drop(&mut self) {
        // A full mailbox already guarantees another cleanup pass.
        let _ = self.queue.try_send(None);
    }
}

#[derive(PartialEq, Eq)]
enum Stamp {
    Missing,
    Directory,
    File {
        identity: (u64, u64),
        length: u64,
        modified: (i64, i64),
        changed: (i64, i64),
    },
}

fn stamp(path: &Path) -> Option<Stamp> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_file() => Some(Stamp::File {
            identity: (m.dev(), m.ino()),
            length: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        }),
        // A directory replacing a JSON section must invalidate its health,
        // even when native registration has not completed.
        Ok(m) if m.is_dir() => Some(Stamp::Directory),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(Stamp::Missing),
        // Never open or follow a special file on the periodic path.
        _ => None,
    }
}

pub(super) struct Reconciliation {
    files: BTreeMap<PathBuf, Option<Stamp>>,
    next: Instant,
}

impl Reconciliation {
    pub(super) fn new(directory: &Path) -> Self {
        let directory = normalize_path(directory.to_owned());
        let files = crate::SECTION_DESCRIPTORS
            .iter()
            .map(|section| section.file_name)
            .chain(super::LEGACY_ROOT_FILES)
            .map(|name| {
                let path = directory.join(name);
                let initial = stamp(&path);
                (path, initial)
            })
            .collect();
        Self {
            files,
            next: Instant::now() + INTERVAL,
        }
    }

    pub(super) fn wait(
        &mut self,
        events: &mpsc::Receiver<notify::Result<Event>>,
    ) -> Option<BTreeSet<PathBuf>> {
        let mut paths = BTreeSet::new();
        loop {
            // Unrelated events must not restart the reconciliation deadline.
            if Instant::now() >= self.next {
                for (path, previous) in &self.files {
                    if let Some(current) = stamp(path) {
                        if previous.as_ref() != Some(&current) {
                            paths.insert(path.clone());
                        }
                    }
                }
                self.next = Instant::now() + INTERVAL;
                if !paths.is_empty() {
                    return Some(paths);
                }
            }
            match events.recv_timeout(self.next.saturating_duration_since(Instant::now())) {
                Ok(event) => {
                    collect_event_paths(event, &mut paths);
                    return Some(paths);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => return None,
            }
        }
    }

    // Sample only the batch being delivered. An edit elsewhere during
    // debounce must still be detected on the next reconciliation. Never
    // discard a native event based on metadata equality alone.
    pub(super) fn record(&mut self, paths: &BTreeSet<PathBuf>) {
        for path in paths {
            if let Some(previous) = self.files.get_mut(path) {
                *previous = stamp(path);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stalled_registration_neither_delays_reconciliation_nor_retains_closed_receiver() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap().join("core.json");
        let mut check = Reconciliation::new(root.path());
        let (tx, rx) = mpsc::channel();
        let (entered, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        struct Registered(mpsc::Sender<()>, Weak<NativeWatch>);
        impl Drop for Registered {
            fn drop(&mut self) {
                if self.1.upgrade().is_none() {
                    let _ = self.0.send(());
                }
            }
        }
        let (retained, dropped) = mpsc::channel();
        let queue = NativeWatch::worker(move |_, lease| {
            entered.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(Registered(retained.clone(), lease))
        })
        .unwrap();
        let watch = NativeWatch::subscribe(&queue, root.path(), tx);
        started.recv_timeout(Duration::from_secs(2)).unwrap();
        std::fs::write(&path, "{}").unwrap();
        check.next = Instant::now();
        assert_eq!(check.wait(&rx), Some(BTreeSet::from([path])));
        drop(watch);
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        release.send(()).unwrap();
        // The late handle is released while the shared worker is still alive.
        dropped.recv_timeout(Duration::from_secs(2)).unwrap();
    }

    #[test]
    fn failed_registration_keeps_periodic_checks_and_event_channel_alive() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap().join("mcp.json");
        let mut check = Reconciliation::new(root.path());
        let (tx, rx) = mpsc::channel();
        let (failed, failure) = mpsc::channel();
        let queue = NativeWatch::worker(move |_, lease| {
            let watch = lease.upgrade().unwrap();
            watch
                .events
                .send(Ok(Event::new(notify::EventKind::Any)))
                .unwrap();
            failed.send(()).unwrap();
            Err::<(), _>(notify::Error::generic("injected failure"))
        })
        .unwrap();
        let _watch = NativeWatch::subscribe(&queue, root.path(), tx);
        failure.recv_timeout(Duration::from_secs(2)).unwrap();
        rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        std::fs::write(&path, "{}").unwrap();
        check.next = Instant::now();
        assert_eq!(check.wait(&rx), Some(BTreeSet::from([path])));
    }

    #[test]
    fn reconciliation_reports_a_section_replaced_by_a_directory_and_repaired() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("providers.json");
        std::fs::write(&path, b"{}").unwrap();
        let mut check = Reconciliation::new(&root);
        // With no native events, a clean scan must return on disconnect.
        let (tx, rx) = mpsc::channel();
        drop(tx);
        let mut scan = || {
            check.next = Instant::now();
            let paths = check.wait(&rx).unwrap_or_default();
            check.record(&paths);
            paths
        };
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert_eq!(scan(), BTreeSet::from([path.clone()]));
        assert!(scan().is_empty());
        std::fs::remove_dir(&path).unwrap();
        std::fs::write(&path, b"{}").unwrap();
        assert_eq!(scan(), BTreeSet::from([path]));
        assert!(scan().is_empty());
    }

    #[test]
    fn busy_watcher_checks_only_due_changes_and_stops_on_disconnect() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let mcp = root.join("mcp.json");
        let core = root.join("core.json");
        let other = root.join("unrelated.json");
        let mut check = Reconciliation::new(&root);
        let (tx, rx) = mpsc::channel();
        std::fs::write(&mcp, b"{}").unwrap();
        let batch = BTreeSet::from([mcp]);

        // A different edit during debounce has no corresponding native event.
        std::fs::write(&core, b"{}").unwrap();
        check.record(&batch);
        tx.send(Ok(
            Event::new(notify::EventKind::Any).add_path(other.clone())
        ))
        .unwrap();
        check.next = Instant::now();
        let due = check.wait(&rx).unwrap();
        assert_eq!(due, BTreeSet::from([core]));
        check.record(&due);
        check.next = Instant::now();
        assert_eq!(check.wait(&rx).unwrap(), BTreeSet::from([other]));
        drop(tx);
        assert!(check.wait(&rx).is_none());
    }
}
