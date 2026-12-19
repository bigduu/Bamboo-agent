//! The catalog generation tracks membership. Ordinary saves in other stores
//! invalidate just their own cached rows through filesystem notifications.
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Mutex, OnceLock, Weak};

use notify::{PathOp, RecommendedWatcher, Watcher};

use super::*;

#[derive(Debug, Default)]
pub(super) struct ChangedProjections {
    pub paths: HashSet<PathBuf>,
    pub rescan: bool,
}

const FALLBACK_REFRESH: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct PendingChanges {
    changes: ChangedProjections,
    next_poll: Option<Instant>,
}

#[derive(Debug)]
struct Pending {
    released: AtomicBool,
    state: Mutex<PendingChanges>,
}

impl Pending {
    fn new() -> Self {
        Self {
            released: AtomicBool::new(false),
            state: Mutex::new(PendingChanges {
                changes: ChangedProjections::default(),
                next_poll: Some(Instant::now()),
            }),
        }
    }

    fn live(reference: &Weak<Self>) -> Option<Arc<Self>> {
        reference
            .upgrade()
            .filter(|pending| !pending.released.load(Ordering::Acquire))
    }

    fn set_native_available(&self, available: bool) {
        let mut state = self.state.lock().expect("Session projection changes");
        if available {
            // Cover edits between the last fallback scan and native delivery.
            if state.next_poll.take().is_some() {
                state.changes.rescan = true;
            }
        } else {
            state.next_poll.get_or_insert_with(Instant::now);
        }
    }
}

type Subscriptions = Mutex<HashMap<PathBuf, Vec<Weak<Pending>>>>;

struct Registration {
    directory: PathBuf,
    pending: Weak<Pending>,
    #[cfg(test)]
    before_watch: Option<BeforeNativeWatch>,
}

#[derive(Default)]
struct WatchWork {
    registrations: HashMap<usize, Registration>,
    prune_released: bool,
}

#[derive(Clone)]
struct WatchDispatcher {
    work: Arc<Mutex<WatchWork>>,
    wake: SyncSender<()>,
}

// One native watcher per process. The dispatcher coalesces work behind a
// single wake signal. A store discarded before registration leaves no command
// in the queue, even when the native backend is stalled.
static DIRECTORY_WATCHER: OnceLock<Option<WatchDispatcher>> = OnceLock::new();

impl WatchDispatcher {
    fn start() -> io::Result<Self> {
        let work = Arc::new(Mutex::new(WatchWork::default()));
        let worker_work = work.clone();
        let (wake, woken) = mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("bamboo-session-projection-watch".to_owned())
            .spawn(move || Self::run(&worker_work, woken))?;
        Ok(Self { work, wake })
    }

    fn subscribe(&self, directory: &Path, pending: &Arc<Pending>) {
        self.work
            .lock()
            .expect("Session projection watch work")
            .registrations
            .insert(
                Arc::as_ptr(pending) as usize,
                Registration {
                    directory: directory.to_owned(),
                    pending: Arc::downgrade(pending),
                    #[cfg(test)]
                    before_watch: BEFORE_NATIVE_WATCH.with(|hook| hook.borrow_mut().take()),
                },
            );
        let _ = self.wake.try_send(());
    }

    fn release(&self, pending: &Arc<Pending>) {
        pending.released.store(true, Ordering::Release);
        let mut work = self.work.lock().expect("Session projection watch work");
        if work
            .registrations
            .remove(&(Arc::as_ptr(pending) as usize))
            .is_none()
        {
            work.prune_released = true;
            drop(work);
            let _ = self.wake.try_send(());
        }
    }

    fn run(work: &Mutex<WatchWork>, woken: Receiver<()>) {
        let mut watcher: Option<DirectoryWatcher> = None;
        while woken.recv().is_ok() {
            let changes = std::mem::take(&mut *work.lock().expect("Session projection watch work"));
            if let (true, Some(watcher)) = (changes.prune_released, watcher.as_mut()) {
                watcher.prune_released();
            }
            for registration in changes.registrations.into_values() {
                if Pending::live(&registration.pending).is_none() {
                    continue;
                }
                let result = (|| {
                    if watcher.is_none() {
                        watcher = Some(DirectoryWatcher::new()?);
                    }
                    watcher
                        .as_mut()
                        .expect("Session projection watcher initialized")
                        .subscribe(registration)
                })();
                if let Err(error) = result {
                    tracing::warn!(%error, "could not watch Session projection files");
                }
            }
        }
    }
}

struct DirectoryWatcher {
    watcher: RecommendedWatcher,
    subscriptions: Arc<Subscriptions>,
    available: bool,
}

#[cfg(test)]
type BeforeNativeWatch = Box<dyn FnOnce() + Send>;

#[cfg(test)]
thread_local! {
    static BEFORE_NATIVE_WATCH: std::cell::RefCell<Option<BeforeNativeWatch>> =
        const { std::cell::RefCell::new(None) };
}

impl DirectoryWatcher {
    fn new() -> notify::Result<Self> {
        let subscriptions = Arc::new(Subscriptions::default());
        let callbacks = subscriptions.clone();
        let watcher = notify::recommended_watcher(move |event| Self::observe(&callbacks, event))?;
        Ok(Self {
            watcher,
            subscriptions,
            available: false,
        })
    }

    fn request_rescan(by_directory: &HashMap<PathBuf, Vec<Weak<Pending>>>) {
        for pending in by_directory.values().flatten().filter_map(Pending::live) {
            pending
                .state
                .lock()
                .expect("Session projection changes")
                .changes
                .rescan = true;
        }
    }

    fn set_available(&mut self, available: bool) {
        if self.available == available {
            return;
        }
        self.available = available;
        let subscriptions = self
            .subscriptions
            .lock()
            .expect("Session projection subscriptions");
        for pending in subscriptions.values().flatten().filter_map(Pending::live) {
            pending.set_native_available(available);
        }
    }

    fn begin_native_update(&mut self) {
        // FSEvents stops the shared stream while its path set changes. Keep
        // established observers readable if the replacement stream stalls.
        #[cfg(target_os = "macos")]
        self.set_available(false);
    }

    fn finish_native_update(&mut self, started: notify::Result<()>) {
        self.set_available(started.is_ok());
        if let Err(error) = started {
            tracing::warn!(%error, "could not start Session projection watcher");
        }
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
            Self::request_rescan(&by_directory);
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
                    for pending in pending.iter().filter_map(Pending::live) {
                        pending
                            .state
                            .lock()
                            .expect("Session projection changes")
                            .changes
                            .paths
                            .insert(relative.to_owned());
                    }
                }
            }
        }
    }

    fn subscribe(&mut self, registration: Registration) -> notify::Result<()> {
        let directory = registration
            .directory
            .canonicalize()
            .map_err(notify::Error::io)?;
        let pending = registration.pending;
        if Pending::live(&pending).is_none() {
            return Ok(());
        }
        let first = {
            let mut subscriptions = self
                .subscriptions
                .lock()
                .expect("Session projection subscriptions");
            let listeners = subscriptions.entry(directory.clone()).or_default();
            listeners.push(pending.clone());
            listeners.len() == 1
        };
        // Native watch/unwatch can wait for the same thread that delivers
        // callbacks. Do not hold the subscription lock while calling either.
        if first {
            let was_available = self.available;
            self.begin_native_update();
            #[cfg(test)]
            if let Some(before_watch) = registration.before_watch {
                before_watch();
            }
            match self
                .watcher
                .update_paths(vec![PathOp::watch_recursive(directory.clone())])
            {
                Ok(()) => self.finish_native_update(Ok(())),
                Err(error) if error.origin.is_some() => {
                    // The only operation was rejected. Existing paths did not change.
                    self.subscriptions
                        .lock()
                        .expect("Session projection subscriptions")
                        .remove(&directory);
                    self.set_available(was_available);
                    return Err(error.source);
                }
                // The path was installed but the native stream failed to start.
                Err(error) => self.finish_native_update(Err(error.source)),
            }
        } else if !self.available {
            self.restart_stream(directory);
        }
        if let Some(pending) = Pending::live(&pending) {
            pending.set_native_available(self.available);
        }
        Ok(())
    }

    fn prune_released(&mut self) {
        let retired = {
            let mut retired = Vec::new();
            let mut subscriptions = self
                .subscriptions
                .lock()
                .expect("Session projection subscriptions");
            subscriptions.retain(|directory, listeners| {
                listeners.retain(|pending| Pending::live(pending).is_some());
                let remaining = !listeners.is_empty();
                if !remaining {
                    retired.push(directory.clone());
                }
                remaining
            });
            retired
        };
        self.retire_paths(retired);
    }

    fn retire_paths(&mut self, retired: Vec<PathBuf>) {
        if retired.is_empty() {
            return;
        }
        self.begin_native_update();
        let mut ops: Vec<_> = retired.into_iter().map(PathOp::unwatch).collect();
        while !ops.is_empty() {
            match self.watcher.update_paths(ops) {
                Ok(()) => return self.finish_native_update(Ok(())),
                Err(error) if error.origin.is_some() => {
                    // A stale path stops the batch. Still retire every later path.
                    tracing::debug!(error = %error.source, "could not remove Session projection watch");
                    ops = error.remaining;
                }
                Err(error) => return self.finish_native_update(Err(error.source)),
            }
        }

        // On macOS a path error can mask a stream restart failure. Reapply
        // a live root without holding the callback lock before declaring success.
        #[cfg(target_os = "macos")]
        {
            let live = self
                .subscriptions
                .lock()
                .expect("Session projection subscriptions")
                .keys()
                .next()
                .cloned();
            if let Some(root) = live {
                return self.restart_stream(root);
            }
        }
        self.finish_native_update(Ok(()));
    }

    fn restart_stream(&mut self, root: PathBuf) {
        // Empty batches do nothing in notify 9. Reapply a configured root.
        let started = self
            .watcher
            .update_paths(vec![PathOp::watch_recursive(root)])
            .map_err(|error| error.source);
        self.finish_native_update(started);
    }
}

pub(super) struct ProjectionChanges {
    pending: Arc<Pending>,
    watch: Option<WatchDispatcher>,
}

impl std::fmt::Debug for ProjectionChanges {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProjectionChanges")
            .field("pending", &self.pending)
            .finish_non_exhaustive()
    }
}

impl ProjectionChanges {
    pub fn new(directory: &Path) -> Self {
        let watch = DIRECTORY_WATCHER
            .get_or_init(|| {
                WatchDispatcher::start()
                    .inspect_err(|error| {
                        tracing::warn!(%error, "could not start Session projection watcher worker");
                    })
                    .ok()
            })
            .clone();
        Self::with_dispatcher(directory, watch)
    }

    fn with_dispatcher(directory: &Path, watch: Option<WatchDispatcher>) -> Self {
        let pending = Arc::new(Pending::new());
        if let Some(watch) = &watch {
            watch.subscribe(directory, &pending);
        }
        Self { pending, watch }
    }

    pub fn take(&self) -> ChangedProjections {
        let mut state = self
            .pending
            .state
            .lock()
            .expect("Session projection changes");
        let mut changes = std::mem::take(&mut state.changes);
        if let Some(next_poll) = state.next_poll.as_mut() {
            let now = Instant::now();
            if now >= *next_poll {
                changes.rescan = true;
                *next_poll = now + FALLBACK_REFRESH;
            }
        }
        changes
    }
}

impl Drop for ProjectionChanges {
    fn drop(&mut self) {
        if let Some(watch) = &self.watch {
            watch.release(&self.pending);
        }
    }
}

#[cfg(feature = "test-utils")]
impl SessionStoreV2 {
    /// Keep this reader on its current snapshot while a peer commits.
    /// Direct repairs from the authoritative session still run.
    pub async fn hold_session_list_refresh_for_test(&self) -> impl Drop + '_ {
        self.projection_refresh.lock().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_stores_open_and_drop_while_native_projection_watch_is_pending() {
        let directory = tempfile::tempdir().unwrap();
        let home = directory.path().to_path_buf();
        let (entered, watch_entered) = std::sync::mpsc::channel();
        let (release, watch_released) = std::sync::mpsc::channel();
        let (open_peer, watch_is_pending) = tokio::sync::oneshot::channel();
        let (finished, stores_finished) = std::sync::mpsc::channel();
        let host = std::thread::spawn(move || {
            BEFORE_NATIVE_WATCH.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    let _ = entered.send(());
                    let _ = watch_released.recv();
                }));
            });
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let store = SessionStoreV2::new(home.clone()).await.unwrap();
                    watch_is_pending.await.unwrap();
                    let peer = SessionStoreV2::new(home).await.unwrap();
                    store.refresh_session_list_snapshot().await.unwrap();
                    peer.refresh_session_list_snapshot().await.unwrap();
                    drop(store);
                    drop(peer);
                    finished.send(()).unwrap();
                });
        });
        watch_entered
            .recv_timeout(Duration::from_secs(10))
            .expect("the first store reached native registration");
        open_peer.send(()).unwrap();
        let outcome = stores_finished.recv_timeout(Duration::from_secs(3));
        release.send(()).unwrap();
        host.join().unwrap();
        outcome.expect("both stores should refresh and drop while native registration is held");
    }

    #[test]
    fn peer_stores_share_a_directory_registration_until_the_last_drop() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().canonicalize().unwrap();
        let mut watch = DirectoryWatcher::new().unwrap();
        let first = attach_native_watch(&mut watch, &directory);
        let peer = attach_native_watch(&mut watch, &directory);
        assert!(is_native(&first));
        assert!(is_native(&peer));
        let subscriber_count = |watch: &DirectoryWatcher| {
            watch
                .subscriptions
                .lock()
                .unwrap()
                .get(&directory)
                .map_or(0, Vec::len)
        };
        assert_eq!(subscriber_count(&watch), 2);
        first.released.store(true, Ordering::Release);
        drop(first);
        watch.prune_released();
        assert_eq!(subscriber_count(&watch), 1);
        peer.released.store(true, Ordering::Release);
        drop(peer);
        watch.prune_released();
        assert_eq!(subscriber_count(&watch), 0);
    }

    #[test]
    fn stale_unwatch_does_not_leave_later_retired_directories_registered() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().canonicalize().unwrap();
        let mut watch = DirectoryWatcher::new().unwrap();
        let pending = attach_native_watch(&mut watch, &directory);
        assert!(is_native(&pending));
        assert_eq!(watch.watcher.watched_paths().unwrap().len(), 1);
        drop(pending);
        watch.retire_paths(vec![directory.join("never-watched"), directory]);
        assert!(watch.watcher.watched_paths().unwrap().is_empty());
    }

    #[test]
    fn a_new_peer_retries_a_configured_watch_after_stream_start_fails() {
        let temp = tempfile::tempdir().unwrap();
        let mut watch = DirectoryWatcher::new().unwrap();
        let first = attach_native_watch(&mut watch, temp.path());
        assert!(is_native(&first));

        watch.finish_native_update(Err(notify::Error::generic("controlled stream start error")));
        assert!(!is_native(&first));

        let peer = attach_native_watch(&mut watch, temp.path());
        assert!(is_native(&first));
        assert!(is_native(&peer));
    }

    #[test]
    fn an_unavailable_watch_uses_periodic_full_refreshes() {
        let temp = tempfile::tempdir().unwrap();
        let observer = ProjectionChanges::new(&temp.path().join("missing"));
        assert!(!is_native(&observer.pending));
        assert!(observer.take().rescan);
        assert!(!observer.take().rescan);
        observer.pending.state.lock().unwrap().next_poll = Some(Instant::now());
        assert!(observer.take().rescan);
    }

    fn is_native(pending: &Pending) -> bool {
        pending.state.lock().unwrap().next_poll.is_none()
    }

    fn attach_native_watch(watch: &mut DirectoryWatcher, directory: &Path) -> Arc<Pending> {
        let pending = Arc::new(Pending::new());
        watch
            .subscribe(Registration {
                directory: directory.to_owned(),
                pending: Arc::downgrade(&pending),
                before_watch: None,
            })
            .unwrap();
        pending
    }

    fn wait_until(mut ready: impl FnMut() -> bool, description: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready() {
            assert!(Instant::now() < deadline, "{description}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn hold_next_watch() -> (Receiver<()>, mpsc::Sender<()>) {
        let (entered, watch_entered) = mpsc::channel();
        let (release, watch_released) = mpsc::channel();
        BEFORE_NATIVE_WATCH.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                let _ = entered.send(());
                let _ = watch_released.recv();
            }));
        });
        (watch_entered, release)
    }

    #[test]
    fn registration_gap_is_rescanned_then_peers_receive_incremental_changes() {
        let temp = tempfile::tempdir().unwrap();
        let relative = Path::new("fixture-session/session.json");
        let file = temp.path().join(relative);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let watch = WatchDispatcher::start().unwrap();
        let (entered, release) = hold_next_watch();
        let first = ProjectionChanges::with_dispatcher(temp.path(), Some(watch.clone()));
        entered.recv_timeout(Duration::from_secs(10)).unwrap();
        let peer = ProjectionChanges::with_dispatcher(temp.path(), Some(watch.clone()));
        assert!(first.take().rescan);
        assert!(peer.take().rescan);
        std::fs::write(&file, b"{}").unwrap();
        release.send(()).unwrap();

        wait_until(
            || is_native(&first.pending) && is_native(&peer.pending),
            "both observers attach to the native directory",
        );
        assert!(
            first.take().rescan,
            "reconcile the initial registration gap"
        );
        assert!(peer.take().rescan, "reconcile the peer registration gap");
        assert!(!first.take().rescan);
        assert!(!peer.take().rescan);

        std::fs::write(&file, b"{\"updated\":true}").unwrap();
        let mut first_received = false;
        let mut peer_received = false;
        wait_until(
            || {
                first_received |= first.take().paths.contains(relative);
                peer_received |= peer.take().paths.contains(relative);
                first_received && peer_received
            },
            "native edits reach both observers without a full refresh",
        );

        drop(first);
        drop(peer);
        let (entered, release) = hold_next_watch();
        let reopened = ProjectionChanges::with_dispatcher(temp.path(), Some(watch));
        entered
            .recv_timeout(Duration::from_secs(10))
            .expect("the last drop retires the directory before it is registered again");
        release.send(()).unwrap();
        wait_until(
            || is_native(&reopened.pending),
            "reopened native registration",
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_stalled_stream_restart_temporarily_polls_established_observers() {
        let first_dir = tempfile::tempdir().unwrap();
        let next_dir = tempfile::tempdir().unwrap();
        let watch = WatchDispatcher::start().unwrap();
        let first = ProjectionChanges::with_dispatcher(first_dir.path(), Some(watch.clone()));
        wait_until(|| is_native(&first.pending), "first native registration");
        assert!(first.take().rescan);
        assert!(!first.take().rescan);

        let (entered, release) = hold_next_watch();
        let next = ProjectionChanges::with_dispatcher(next_dir.path(), Some(watch));
        entered.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(!is_native(&first.pending));
        assert!(first.take().rescan, "refresh while the stream is stalled");
        assert!(!first.take().rescan);
        release.send(()).unwrap();

        wait_until(
            || is_native(&first.pending) && is_native(&next.pending),
            "shared native stream is restored",
        );
        assert!(first.take().rescan, "reconcile the restarted stream's gap");
        assert!(!first.take().rescan);
    }
}
