//! One FIFO per session. Owned writes run on the consumer. Transactions
//! borrowing caller state retain their turn until the caller drops its guard.
//! Neither kind of operation can bypass the other or block a different ID.
use dashmap::DashMap;
use std::sync::{Arc, Weak};
use std::{future::Future, io, pin::Pin};
use tokio::sync::{mpsc, oneshot};

type Job = Pin<Box<dyn Future<Output = ()> + Send>>;
type Routes = DashMap<String, Weak<Writer>>;

#[derive(Clone, Default)]
pub(super) struct Writers {
    routes: Arc<Routes>,
    // Keep the consumer for the life of the bound Root, not the store.
    active: Option<Arc<Writer>>,
}

pub(super) struct Writer {
    id: String,
    routes: Arc<Routes>,
    tx: mpsc::Sender<Job>,
}

impl Drop for Writer {
    fn drop(&mut self) {
        // An upgrade racing the last drop either kept this writer alive
        // or installed a successor. Never remove the successor.
        self.routes
            .remove_if(&self.id, |_, slot| std::ptr::eq(slot.as_ptr(), self));
    }
}

impl Writers {
    pub(super) fn bind(&self, id: &str) -> Self {
        Self {
            routes: self.routes.clone(),
            active: tokio::runtime::Handle::try_current()
                .ok()
                .map(|_| self.for_session(id)),
        }
    }

    pub(super) fn for_session(&self, id: &str) -> Arc<Writer> {
        if let Some(writer) = self.active.as_ref().filter(|w| w.id == id) {
            return writer.clone();
        }
        let mut slot = self.routes.entry(id.to_owned()).or_default();
        if let Some(writer) = slot.upgrade() {
            return writer;
        }
        // Reserve before cloning the candidate. Only one staged successor
        // can occupy the queue while its predecessor is being committed.
        let (tx, mut rx) = mpsc::channel::<Job>(1);
        let writer = Arc::new(Writer {
            id: id.to_owned(),
            routes: self.routes.clone(),
            tx,
        });
        *slot = Arc::downgrade(&writer);
        drop(slot);
        tokio::spawn(async move {
            while let Some(job) = rx.recv().await {
                job.await;
            }
        });
        writer
    }

    pub(super) fn owns(&self, guard: &SessionLockGuard, id: &str) -> bool {
        guard.writer.id == id
            && Arc::ptr_eq(&guard.writer.routes, &self.routes)
            && !guard.release.is_closed()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.routes.len()
    }
}

/// An exclusive turn for transactions that borrow caller-owned state.
/// Dropping the sender releases the worker, including on cancellation.
pub struct SessionLockGuard {
    release: oneshot::Sender<()>,
    writer: Arc<Writer>,
}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "session writer stopped")
}

impl Writer {
    pub(super) async fn submit<T, F>(
        self: Arc<Self>,
        make: impl FnOnce() -> F + Send,
    ) -> io::Result<(T, SessionLockGuard)>
    where
        T: Send + 'static,
        F: Future<Output = io::Result<T>> + Send + 'static,
    {
        let permit = self.tx.reserve().await.map_err(|_| stopped())?;
        let (mut reply, receive) = oneshot::channel();
        let work = make();
        let writer = Arc::downgrade(&self);
        permit.send(Box::pin(async move {
            let Some(writer) = writer.upgrade() else {
                return;
            };
            let result = tokio::select! {
                biased;
                _=reply.closed()=>return,
                result=work=>result,
            };
            // Keep ordered publication through the caller's synchronous
            // cache callback. A dropped reply cannot strand the consumer.
            let (release, done) = oneshot::channel();
            if reply
                .send(result.map(|value| (value, SessionLockGuard { release, writer })))
                .is_ok()
            {
                let _ = done.await;
            }
        }));
        receive.await.map_err(|_| stopped())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn borrowed_and_owned_writes_share_order_but_other_sessions_progress() {
        let routes = Writers::default();
        let bound = routes.bind("a");
        let (_, first) = routes
            .for_session("a")
            .submit(|| async { Ok(()) })
            .await
            .unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let enqueue = |n| {
            let count = count.clone();
            bound.for_session("a").submit(move || async move {
                assert_eq!(count.fetch_add(1, Ordering::SeqCst), n);
                Ok(n)
            })
        };
        let mut waiting = Box::pin(enqueue(0));
        let mut last = Box::pin(enqueue(1));
        for job in [&mut waiting, &mut last] {
            std::future::poll_fn(|cx| {
                assert!(job.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        }
        let _other = routes
            .for_session("b")
            .submit(|| async { Ok(()) })
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        drop(first);
        let (_, turn) = waiting.await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 1);
        drop(turn);
        assert_eq!(last.await.unwrap().0, 1);
    }

    #[tokio::test]
    async fn cancelled_queue_item_and_failed_write_do_not_commit_or_stop_successor() {
        let routes = Writers::default().bind("cancel");
        let get = || routes.for_session("cancel");
        let (_, first) = get().submit(|| async { Ok(()) }).await.unwrap();
        let mut cancelled = Box::pin(get().submit(|| async {
            panic!("cancelled work must never start");
            #[allow(unreachable_code)]
            Ok(())
        }));
        std::future::poll_fn(|cx| {
            assert!(cancelled.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(cancelled);
        drop(first);
        let failure = get()
            .submit(|| async { Err::<(), _>(io::Error::other("refused")) })
            .await;
        assert!(matches!(failure,Err(e) if e.to_string()=="refused"));
        assert_eq!(get().submit(|| async { Ok(42) }).await.unwrap().0, 42);
    }
}
