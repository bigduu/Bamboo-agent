use futures::stream::{FuturesOrdered, StreamExt};
use std::collections::VecDeque;
use std::future::Future;

// Keep large debug futures off the runner's poll frame. Erase the nested
// application type here so proving Send for the full loop stays bounded.
#[cfg(debug_assertions)]
#[inline(never)]
pub(super) fn application<'a, F: Future + Send + 'a>(
    make: impl FnOnce() -> F,
) -> futures::future::BoxFuture<'a, F::Output> {
    Box::pin(make())
}

#[cfg(not(debug_assertions))]
pub(super) use bamboo_domain::future::boxed_for_debug as application;

/// A bounded, already admitted window. Applying a result can wait for space
/// on the Child event channel. The forwarder may need a storage guard held
/// across an await by a sibling, so keep polling siblings during that wait.
/// Only the caller applies outcomes, in order. Dropping this window cancels
/// unfinished futures together with the round, including on early return.
pub(super) struct Admitted<F: Future> {
    pending: FuturesOrdered<F>,
    shared_reads_only: bool,
    ready: VecDeque<F::Output>,
}

impl<F: Future> Admitted<F> {
    pub(super) fn new(pending: FuturesOrdered<F>, shared_reads_only: bool) -> Self {
        Self {
            pending,
            shared_reads_only,
            ready: VecDeque::new(),
        }
    }

    pub(super) async fn next(&mut self) -> Option<F::Output> {
        match self.ready.pop_front() {
            Some(value) => Some(value),
            None => self.pending.next().await,
        }
    }

    pub(super) async fn while_applying<T>(&mut self, apply: impl Future<Output = T>) -> T {
        tokio::pin!(apply);
        if !self.shared_reads_only || self.pending.is_empty() {
            return apply.await;
        }
        loop {
            tokio::select! {
                biased;
                value = &mut apply => return value,
                Some(value) = self.pending.next(), if !self.pending.is_empty() => {
                    self.ready.push_back(value);
                }
            }
        }
    }
}
