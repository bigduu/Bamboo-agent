use std::cell::Cell;
use std::future::Future;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Duration;

use tokio::time::Instant;

const LOOKUP_BUDGET: Duration = Duration::from_millis(150);
const RETRY_DELAY: Duration = Duration::from_secs(2);

// One timeout per running agent loop. Drop the waiter at its deadline.
// The transport may finish authentication or drain a private reply.
// A different input or scope can retry immediately.
tokio::task_local! {
    static RETRY: Cell<Option<(u64, Instant)>>;
}

pub(in crate::runtime::runner) async fn for_run<T>(run: impl Future<Output = T>) -> T {
    RETRY.scope(Cell::new(None), run).await
}

pub(super) fn clear() {
    let _ = RETRY.try_with(|slot| slot.set(None));
}

pub(super) async fn recall<K: Hash, T>(
    key: K,
    lookup: impl Future<Output = Option<T>>,
) -> Option<T> {
    // Only fingerprint the input on a timeout or during backoff. A successful
    // lookup, even an empty one, must observe changes on the very next round.
    let fingerprint = || {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish()
    };
    if let Ok(Some((previous, retry_at))) = RETRY.try_with(Cell::get) {
        if Instant::now() < retry_at && previous == fingerprint() {
            return None;
        }
        clear();
    }
    match tokio::time::timeout(LOOKUP_BUDGET, lookup).await {
        Ok(result) => result,
        Err(_) => {
            let _ = RETRY
                .try_with(|slot| slot.set(Some((fingerprint(), Instant::now() + RETRY_DELAY))));
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::pending;

    async fn slow() -> Option<&'static str> {
        pending().await
    }

    async fn unexpected() -> Option<&'static str> {
        panic!("the unchanged input already exhausted its lookup budget")
    }

    #[tokio::test(start_paused = true)]
    async fn continuing_tool_turns_share_a_timeout_but_retry_at_the_deadline() {
        for_run(async {
            let start = Instant::now();
            assert_eq!(recall("same", slow()).await, None);
            assert_eq!(start.elapsed(), LOOKUP_BUDGET);
            for _ in 0..20 {
                assert_eq!(recall("same", unexpected()).await, None);
            }
            assert_eq!(start.elapsed(), LOOKUP_BUDGET);
            tokio::time::advance(RETRY_DELAY - Duration::from_millis(1)).await;
            assert_eq!(recall("same", unexpected()).await, None);
            tokio::time::advance(Duration::from_millis(1)).await;
            assert_eq!(recall("same", async { Some("fresh") }).await, Some("fresh"));
            assert_eq!(recall("same", async { None::<&str> }).await, None);
            assert_eq!(
                recall("same", async { Some("changed") }).await,
                Some("changed")
            );
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn changed_input_or_scope_retries_immediately_and_forgets_old_timeouts() {
        for_run(async {
            let original = ("session", "input", "query", "project", "section");
            for changed in [
                ("session", "next", "query", "project", "section"),
                ("session", "input", "edit", "project", "section"),
                ("session", "input", "query", "other", "section"),
                ("session", "input", "query", "project", "other"),
            ] {
                assert_eq!(recall(original, slow()).await, None);
                assert_eq!(recall(changed, async { Some(1) }).await, Some(1));
                assert_eq!(recall(original, async { Some(2) }).await, Some(2));
            }
            assert_eq!(recall(original, slow()).await, None);
            clear();
            assert_eq!(recall(original, async { Some(3) }).await, Some(3));
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn overlapping_runs_do_not_share_timeouts_or_keep_late_reads_alive() {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let first = for_run(async {
            let (producer, reply) = tokio::sync::oneshot::channel::<u8>();
            assert_eq!(recall("same", async { reply.await.ok() }).await, None);
            assert!(producer.is_closed());
            tx.send(()).unwrap();
            tokio::task::yield_now().await;
            assert_eq!(recall("same", unexpected()).await, None);
        });
        let second = for_run(async {
            rx.await.unwrap();
            assert_eq!(recall("same", async { Some(1) }).await, Some(1));
        });
        tokio::join!(first, second);
        assert_eq!(for_run(recall("same", async { Some(2) })).await, Some(2));
    }
}
