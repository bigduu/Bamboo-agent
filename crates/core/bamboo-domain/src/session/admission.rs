//! A synchronous cancellation fence for a single child delivery.
//!
//! Preparation may await freely. The actual queue send or filesystem rename
//! runs inside `commit`, under the same lock used by the caller's cancellation
//! guard. A cancelled caller therefore cannot race a late delivery commit.

use crate::poison::recover_silently;
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum State {
    #[default]
    Pending,
    Cancelled,
    Committed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AdmissionCommit<T> {
    Committed(T),
    AlreadyCommitted,
    Cancelled,
}

impl<T> AdmissionCommit<T> {
    /// Transform the result of a new commit only. Neither an earlier commit nor
    /// cancellation grants permission to publish the caller's payload.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> AdmissionCommit<U> {
        match self {
            Self::Committed(value) => AdmissionCommit::Committed(f(value)),
            Self::AlreadyCommitted => AdmissionCommit::AlreadyCommitted,
            Self::Cancelled => AdmissionCommit::Cancelled,
        }
    }
}

#[derive(Debug, Default)]
struct AdmissionState {
    state: State,
    cancellation_waiters: Vec<Waker>,
    deadline: Option<std::time::Instant>,
}

#[derive(Debug, Clone, Default)]
pub struct AdmissionGate(Arc<Mutex<AdmissionState>>);

impl AdmissionGate {
    // Explicit cancellation and a deadline observed at commit must both
    // release this lock before waking a waiter that may check the same gate.
    fn cancel_pending(mut inner: std::sync::MutexGuard<'_, AdmissionState>) {
        inner.state = State::Cancelled;
        let waiters = std::mem::take(&mut inner.cancellation_waiters);
        drop(inner);
        for waiter in waiters {
            waiter.wake();
        }
    }

    /// Bound the physical commit itself. This is not a timer or a recovered
    /// grant; caller cancellation still uses the same commit/cancel mutex.
    pub fn with_deadline(deadline: std::time::Instant) -> Self {
        Self(Arc::new(Mutex::new(AdmissionState {
            deadline: Some(deadline),
            ..AdmissionState::default()
        })))
    }

    /// Compare the process-local cancellation fence, never its current state.
    /// This lets an execution bind a producer offer to the proof captured for
    /// that same fence without trusting a client-provided identifier.
    pub fn same_instance(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn cancel_if_pending(&self) {
        let inner = recover_silently(self.0.lock());
        if inner.state == State::Pending {
            Self::cancel_pending(inner);
        }
    }

    /// Wake a pending admission owner as soon as cancellation wins. The
    /// registration and state check share the commit/cancel mutex, so there is
    /// no lost wakeup between a caller dropping and an owner parking.
    pub async fn cancelled(&self) {
        poll_fn(|cx| {
            let mut inner = recover_silently(self.0.lock());
            if inner.state == State::Cancelled {
                Poll::Ready(())
            } else {
                if !inner
                    .cancellation_waiters
                    .iter()
                    .any(|waiter| waiter.will_wake(cx.waker()))
                {
                    inner.cancellation_waiters.push(cx.waker().clone());
                }
                Poll::Pending
            }
        })
        .await
    }

    pub fn is_cancelled(&self) -> bool {
        recover_silently(self.0.lock()).state == State::Cancelled
    }

    pub fn is_committed(&self) -> bool {
        recover_silently(self.0.lock()).state == State::Committed
    }

    /// Runs a synchronous, non-yielding admission commit. An error leaves the
    /// gate pending so cancellation can still win a subsequent retry.
    pub fn commit<T, E>(
        &self,
        commit: impl FnOnce() -> Result<T, E>,
    ) -> Result<AdmissionCommit<T>, E> {
        let mut inner = recover_silently(self.0.lock());
        if inner.state == State::Pending
            && inner
                .deadline
                .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            Self::cancel_pending(inner);
            return Ok(AdmissionCommit::Cancelled);
        }
        match inner.state {
            State::Cancelled => Ok(AdmissionCommit::Cancelled),
            State::Committed => Ok(AdmissionCommit::AlreadyCommitted),
            State::Pending => {
                let value = commit()?;
                inner.state = State::Committed;
                inner.cancellation_waiters.clear();
                Ok(AdmissionCommit::Committed(value))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_physical_commit_is_cancelled_without_running_the_effect() {
        let gate = AdmissionGate::with_deadline(std::time::Instant::now());
        assert_eq!(
            gate.commit(|| -> Result<(), ()> { panic!("expired effect") }),
            Ok(AdmissionCommit::Cancelled)
        );
        assert!(gate.is_cancelled());
    }

    #[test]
    fn cancellation_and_commit_are_linearized_and_idempotent() {
        let gate = AdmissionGate::default();
        gate.cancel_if_pending();
        assert_eq!(
            gate.commit(|| Ok::<_, ()>(1)),
            Ok(AdmissionCommit::Cancelled)
        );

        let gate = AdmissionGate::default();
        assert_eq!(
            gate.commit(|| Ok::<_, ()>(1)),
            Ok(AdmissionCommit::Committed(1))
        );
        gate.cancel_if_pending();
        assert_eq!(
            gate.commit(|| Ok::<_, ()>(2)),
            Ok(AdmissionCommit::AlreadyCommitted)
        );
    }

    #[test]
    fn failed_commit_remains_cancellable() {
        let gate = AdmissionGate::default();
        assert_eq!(gate.commit(|| Err::<(), _>("failed")), Err("failed"));
        gate.cancel_if_pending();
        assert!(gate.is_cancelled());
    }
}
