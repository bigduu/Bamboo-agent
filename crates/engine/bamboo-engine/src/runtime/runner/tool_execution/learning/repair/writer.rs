//! Overlap the durable sidecar write with the next round. Only verified
//! evidence crosses this boundary. Storage rechecks lifetime and project
//! under the session lock before publishing.
use std::{future::Future, pin::Pin};
use tokio::sync::mpsc;

struct Write {
    job: Pin<Box<dyn Future<Output = ()> + Send>>,
}

tokio::task_local! {
    static WRITER: mpsc::Sender<Write>;
}

/// One in flight and one queued per run. No detached task. Both normal
/// return and a returned cancellation drain accepted writes. Dropping the
/// whole run drops the queue, just as it would drop an inline save.
pub(in crate::runtime::runner) fn with_repair_writer<'a, T: Send + 'a>(
    run: impl Future<Output = T> + Send + 'a,
) -> Pin<Box<dyn Future<Output = T> + Send + 'a>> {
    Box::pin(async move {
        let (tx, mut rx) = mpsc::channel::<Write>(1);
        let writes = async move {
            while let Some(write) = rx.recv().await {
                write.job.await;
            }
        };
        let (result, ()) = tokio::join!(WRITER.scope(tx, run), writes);
        result
    })
}

pub(super) async fn submit(write: impl Future<Output = ()> + Send + 'static) {
    if let Ok(tx) = WRITER.try_with(Clone::clone) {
        if let Err(unsubmitted) = tx
            .send(Write {
                job: Box::pin(write),
            })
            .await
        {
            unsubmitted.0.job.await;
        }
    } else {
        write.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn slow_disk_overlaps_next_round_and_drains_in_order_on_error() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let (release, blocked) = oneshot::channel();
        let (started, running) = oneshot::channel();
        let work = with_repair_writer(async {
            let first = order.clone();
            submit(async move {
                started.send(()).unwrap();
                blocked.await.unwrap();
                first.lock().unwrap().push(1);
            })
            .await;
            running.await.unwrap();
            let second = order.clone();
            submit(async move { second.lock().unwrap().push(2) }).await;
            assert!(order.lock().unwrap().is_empty());
            release.send(()).unwrap();
            Err::<(), _>("cancelled")
        });
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), work)
            .await
            .unwrap();
        assert_eq!(outcome, Err("cancelled"));
        assert_eq!(*order.lock().unwrap(), [1, 2]);
    }
}
