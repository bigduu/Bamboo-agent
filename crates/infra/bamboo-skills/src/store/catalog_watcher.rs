use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use tokio::sync::{mpsc, oneshot};

use super::{sync_catalog_watch_registrations, CatalogWatchPlan, SkillWatcherCounters};

const WATCH_REQUEST_CAPACITY: usize = 32;
const NATIVE_WATCH_WORKERS: usize = 4;
static NEXT_WATCH_ID: AtomicU64 = AtomicU64::new(1);
static WATCH_REQUESTS: OnceLock<Result<mpsc::Sender<WatchRequest>, String>> = OnceLock::new();

type Registrations = HashMap<std::path::PathBuf, notify::RecursiveMode>;
type WatchFactory = Box<dyn FnOnce() -> notify::Result<notify::RecommendedWatcher> + Send>;
type WatchReply = oneshot::Sender<notify::Result<WatchReadiness>>;

pub(super) struct WatchReadiness {
    pub(super) changed: bool,
    #[cfg(test)]
    pub(super) registrations: Registrations,
}

enum WatchRequest {
    Start {
        id: u64,
        lease: Weak<()>,
        create: WatchFactory,
        plan: Arc<CatalogWatchPlan>,
        counters: Arc<SkillWatcherCounters>,
        reply: WatchReply,
    },
    Reconcile {
        id: u64,
        plan: Arc<CatalogWatchPlan>,
        reply: WatchReply,
    },
    CollectDropped,
}

struct RegisteredWatch {
    lease: Weak<()>,
    native: Mutex<NativeWatch>,
}

struct NativeWatch {
    native: notify::RecommendedWatcher,
    registrations: Registrations,
    counters: Arc<SkillWatcherCounters>,
}

impl NativeWatch {
    fn reconcile(&mut self, plan: &CatalogWatchPlan) -> WatchReadiness {
        let changed = sync_catalog_watch_registrations(
            &mut self.native,
            plan,
            &mut self.registrations,
            &self.counters,
        );
        WatchReadiness {
            changed,
            #[cfg(test)]
            registrations: self.registrations.clone(),
        }
    }
}

pub(super) struct CatalogWatcher {
    id: u64,
    lease: Option<Arc<()>>,
    requests: mpsc::Sender<WatchRequest>,
}

impl CatalogWatcher {
    pub(super) async fn start(
        create: impl FnOnce() -> notify::Result<notify::RecommendedWatcher> + Send + 'static,
        plan: Arc<CatalogWatchPlan>,
        counters: Arc<SkillWatcherCounters>,
    ) -> notify::Result<(Self, WatchReadiness)> {
        let requests = WATCH_REQUESTS
            .get_or_init(start_native_workers)
            .as_ref()
            .map_err(|error| notify::Error::generic(error))?
            .clone();
        let lease = Arc::new(());
        let worker_lease = Arc::downgrade(&lease);
        let watch = Self {
            id: NEXT_WATCH_ID.fetch_add(1, Ordering::Relaxed),
            lease: Some(lease),
            requests,
        };
        let (reply, ready) = oneshot::channel();
        watch
            .requests
            .send(WatchRequest::Start {
                id: watch.id,
                lease: worker_lease,
                create: Box::new(create),
                plan,
                counters,
                reply,
            })
            .await
            .map_err(|_| worker_unavailable())?;
        let ready = ready.await.map_err(|_| worker_unavailable())??;
        Ok((watch, ready))
    }

    pub(super) async fn reconcile(
        &self,
        plan: Arc<CatalogWatchPlan>,
    ) -> notify::Result<WatchReadiness> {
        let (reply, ready) = oneshot::channel();
        self.requests
            .send(WatchRequest::Reconcile {
                id: self.id,
                plan,
                reply,
            })
            .await
            .map_err(|_| worker_unavailable())?;
        ready.await.map_err(|_| worker_unavailable())?
    }
}

impl Drop for CatalogWatcher {
    fn drop(&mut self) {
        drop(self.lease.take());
        // A full mailbox already guarantees another collection pass.
        let _ = self.requests.try_send(WatchRequest::CollectDropped);
    }
}

fn worker_unavailable() -> notify::Error {
    notify::Error::generic("Skill catalog watcher worker is unavailable")
}

struct WatchWorkers {
    requests: Mutex<mpsc::Receiver<WatchRequest>>,
    watches: Mutex<HashMap<u64, Arc<RegisteredWatch>>>,
}

fn start_native_workers() -> Result<mpsc::Sender<WatchRequest>, String> {
    let (requests, receiver) = mpsc::channel(WATCH_REQUEST_CAPACITY);
    let workers = Arc::new(WatchWorkers {
        requests: Mutex::new(receiver),
        watches: Mutex::new(HashMap::new()),
    });
    // Bound synchronous OS calls without serializing independent Stores.
    for index in 0..NATIVE_WATCH_WORKERS {
        let worker = workers.clone();
        drop(
            std::thread::Builder::new()
                .name(format!("bamboo-skill-watch-{index}"))
                .spawn(move || worker.run())
                .map_err(|error| error.to_string())?,
        );
    }
    Ok(requests)
}

impl WatchWorkers {
    fn run(&self) {
        loop {
            let request = self.requests.lock().unwrap().blocking_recv();
            let Some(request) = request else {
                break;
            };
            self.process(request);
            self.collect_dropped_watches();
        }
    }

    fn collect_dropped_watches(&self) {
        let dropped = {
            let mut watches = self.watches.lock().unwrap();
            let ids: Vec<_> = watches
                .iter()
                .filter_map(|(&id, watch)| (watch.lease.strong_count() == 0).then_some(id))
                .collect();
            ids.into_iter()
                .filter_map(|id| watches.remove(&id))
                .collect::<Vec<_>>()
        };
        // Native teardown can wait for the OS. It owns no shared lock.
        drop(dropped);
    }

    fn process(&self, request: WatchRequest) {
        match request {
            WatchRequest::Start {
                id,
                lease,
                create,
                plan,
                counters,
                reply,
            } => {
                if lease.strong_count() != 0 {
                    let result = create().and_then(|native| {
                        if lease.strong_count() == 0 {
                            return Err(worker_unavailable());
                        }
                        let mut watch = NativeWatch {
                            native,
                            registrations: Registrations::new(),
                            counters,
                        };
                        let ready = watch.reconcile(&plan);
                        if lease.strong_count() != 0 {
                            self.watches.lock().unwrap().insert(
                                id,
                                Arc::new(RegisteredWatch {
                                    lease,
                                    native: Mutex::new(watch),
                                }),
                            );
                        }
                        Ok(ready)
                    });
                    let _ = reply.send(result);
                }
            }
            WatchRequest::Reconcile { id, plan, reply } => {
                let watch = self.watches.lock().unwrap().get(&id).cloned();
                let result = watch
                    .filter(|watch| watch.lease.strong_count() != 0)
                    .map(|watch| watch.native.lock().unwrap().reconcile(&plan))
                    .ok_or_else(worker_unavailable);
                let _ = reply.send(result);
            }
            WatchRequest::CollectDropped => {}
        }
    }
}
