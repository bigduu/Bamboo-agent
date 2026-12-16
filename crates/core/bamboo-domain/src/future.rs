//! Stack management for deeply nested session operations.

use std::future::Future;

/// Construct a large future outside its caller's poll frame when debug assertions are enabled.
///
/// Unoptimized Rust can reserve space for several by-value temporaries even
/// when the operations run sequentially. A factory keeps construction in a
/// separate frame. Polling, borrowing, and cancellation stay on the caller's
/// task. Builds without debug assertions keep the original future without allocation.
///
/// ```
/// let mut value = 0;
/// let operation = bamboo_domain::future::boxed_for_debug(|| async { value += 1 });
/// drop(operation);
/// assert_eq!(value, 0);
/// ```
#[cfg_attr(debug_assertions, inline(never))]
#[cfg_attr(not(debug_assertions), inline)]
pub fn boxed_for_debug<F: Future>(make: impl FnOnce() -> F) -> impl Future<Output = F::Output> {
    #[cfg(debug_assertions)]
    {
        Box::pin(make())
    }
    #[cfg(not(debug_assertions))]
    {
        make()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::task::{Context, Poll, Waker};

    #[test]
    fn pending_operation_keeps_its_borrow_until_caller_cancellation() {
        struct Guard<'a>(&'a Cell<bool>);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }

        let dropped = Cell::new(false);
        let started = Cell::new(false);
        {
            let mut future = std::pin::pin!(boxed_for_debug(|| async {
                let _guard = Guard(&dropped);
                started.set(true);
                std::future::pending::<()>().await;
            }));
            assert!(!started.get());
            let mut cx = Context::from_waker(Waker::noop());
            assert_eq!(future.as_mut().poll(&mut cx), Poll::Pending);
            assert!(started.get());
            assert!(!dropped.get());
        }
        assert!(dropped.get());
    }

    #[test]
    fn debug_builds_keep_the_large_future_out_of_the_caller() {
        let make = || async {
            let bytes = [0_u8; 8192];
            std::future::pending::<()>().await;
            bytes
        };
        let original = std::mem::size_of_val(&make());
        assert!(original >= 8192);
        let wrapped = std::mem::size_of_val(&boxed_for_debug(make));
        if cfg!(debug_assertions) {
            assert_eq!(wrapped, std::mem::size_of::<usize>());
        } else {
            assert_eq!(wrapped, original);
        }
    }
}
