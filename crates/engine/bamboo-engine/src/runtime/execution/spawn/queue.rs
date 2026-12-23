//! Backpressure covers both the channel and jobs parked behind a busy Root.
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use futures::{stream::FuturesUnordered, StreamExt};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

use super::{ChildLaunchLocks, QueuedSpawnJob, SpawnContext, SpawnScheduler};

pub(super) const CAPACITY: usize = 128;

#[derive(Clone)]
pub(super) struct SpawnQueue {
    sender: mpsc::Sender<QueuedSpawnJob>,
    slots: Arc<Semaphore>,
}

pub(super) struct QueuePermit<'a> {
    pub channel: mpsc::Permit<'a, QueuedSpawnJob>,
    pub slot: OwnedSemaphorePermit,
}

pub(super) fn spawn_queue(capacity: usize) -> (SpawnQueue, mpsc::Receiver<QueuedSpawnJob>) {
    let (sender, receiver) = mpsc::channel(capacity);
    (
        SpawnQueue {
            sender,
            slots: Arc::new(Semaphore::new(capacity)),
        },
        receiver,
    )
}

impl SpawnQueue {
    pub(super) async fn reserve(&self) -> Result<QueuePermit<'_>, ()> {
        // Channel capacity alone would be returned when a job moves into
        // the per-Root FIFO. Keep one queue slot until actual dispatch.
        let slot = tokio::select! {
            _ = self.sender.closed() => return Err(()),
            permit = self.slots.clone().acquire_owned() => permit.map_err(|_| ())?,
        };
        let channel = self.sender.reserve().await.map_err(|_| ())?;
        Ok(QueuePermit { channel, slot })
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.slots.available_permits()
    }
}

type Root = Option<String>;

async fn setup(
    ctx: &SpawnContext,
    locks: &ChildLaunchLocks,
    root: Root,
    job: QueuedSpawnJob,
) -> Root {
    SpawnScheduler::run_queued_job(ctx, locks, job).await;
    root
}

/// At most one setup per Root, with a separate sequential queue for entries
/// without a native launch identity. Setup ends at coordinator handoff, so
/// accepted Children can still run concurrently under the Host's own limits.
pub(super) async fn dispatch(
    ctx: SpawnContext,
    locks: ChildLaunchLocks,
    mut rx: mpsc::Receiver<QueuedSpawnJob>,
) {
    if !ctx.external_child_runner.queues_native_root_admission() {
        while let Some(job) = rx.recv().await {
            SpawnScheduler::run_queued_job(&ctx, &locks, job).await;
        }
        return;
    }
    let mut running = FuturesUnordered::new();
    let mut waiting: HashMap<Root, VecDeque<QueuedSpawnJob>> = HashMap::new();
    let mut closed = false;
    loop {
        tokio::select! {
            Some(root) = running.next(), if !running.is_empty() => {
                if let Some(job) = waiting.get_mut(&root).and_then(VecDeque::pop_front) {
                    running.push(setup(&ctx, &locks, root, job));
                } else {
                    waiting.remove(&root);
                }
            }
            next = rx.recv(), if !closed && running.len() < CAPACITY => {
                let Some(job) = next else {
                    closed = true;
                    continue;
                };
                let root = job.startup.as_ref().map(|startup| startup.root_id().to_owned());
                if let Some(pending) = waiting.get_mut(&root) {
                    pending.push_back(job);
                } else {
                    waiting.insert(root.clone(), VecDeque::new());
                    running.push(setup(&ctx, &locks, root, job));
                }
            }
            else => break,
        }
    }
}
