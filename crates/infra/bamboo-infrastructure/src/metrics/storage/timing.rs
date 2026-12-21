//! Opt-in wall-clock diagnostics for #4549, not SQLite syscall accounting.
use std::cell::RefCell;
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Instant;

use super::{Connection, MetricsResult};

tokio::task_local! {
    static COLLECTOR: ();
}

/// Scope the existing collector consumer (including standalone barriers).
#[doc(hidden)]
pub async fn in_collector_timing_scope<T>(future: impl Future<Output = T>) -> T {
    COLLECTOR.scope((), future).await
}

/// Enable with BAMBOO_METRICS_TIMING=1 and debug tracing. No production
/// timestamps, sample allocations or trace records when opted out.
#[doc(hidden)]
pub fn metrics_timing_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("BAMBOO_METRICS_TIMING").is_some_and(|v| v == "1"))
        && tracing::enabled!(target: "bamboo.metrics_sqlite", tracing::Level::DEBUG)
}

pub(super) fn origin(default: &'static str) -> &'static str {
    if COLLECTOR.try_with(|_| ()).is_ok() {
        "collector"
    } else {
        default
    }
}

pub(super) fn nanos(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

#[derive(Clone, Debug)]
pub(super) struct Sample {
    pub phase: &'static str,
    pub elapsed_ns: u64,
    pub ok: bool,
}

thread_local! {
    static SAMPLES: RefCell<Option<Vec<Sample>>> = const { RefCell::new(None) };
}

/// A blocking task owns this buffer. Emit after releasing the database so
/// logging does not take place under the SQLite write lock.
pub(super) struct Scope<'a> {
    path: &'a Path,
    source: &'static str,
    items: usize,
    id: u64,
    active: bool,
}

impl<'a> Scope<'a> {
    pub(super) fn new(path: &'a Path, source: &'static str, items: usize, submitted: Option<Instant>) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let active = cfg!(test) || submitted.is_some();
        let id = if active { NEXT.fetch_add(1, Ordering::Relaxed) } else { 0 };
        if active {
            SAMPLES.with(|samples| {
                *samples.borrow_mut() = Some(Vec::with_capacity(items * 5 + 8));
            });
            if let Some(submitted) = submitted {
                record("blocking_queue", nanos(submitted), true);
            }
        }
        Self { path, source, items, id, active }
    }
}

impl Drop for Scope<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let samples = SAMPLES.with(|samples| samples.borrow_mut().take().unwrap_or_default());
        #[cfg(test)]
        super::batch_probe::timings(self.path, &samples);
        // Keep the test-only path reference harmless in production.
        let _ = self.path;
        if metrics_timing_enabled() {
            for sample in samples {
                tracing::debug!(
                    target: "bamboo.metrics_sqlite",
                    phase = sample.phase, origin = self.source, task_id = self.id,
                    items = self.items, elapsed_ns = sample.elapsed_ns, ok = sample.ok,
                    "metrics timing"
                );
            }
        }
    }
}

fn record(phase: &'static str, elapsed_ns: u64, ok: bool) {
    SAMPLES.with(|samples| {
        if let Some(samples) = samples.borrow_mut().as_mut() {
            samples.push(Sample { phase, elapsed_ns, ok });
        }
    });
}

pub(super) struct Timer {
    phase: &'static str,
    start: Option<Instant>,
    ok: bool,
}

impl Timer {
    pub(super) fn new(phase: &'static str) -> Self {
        Self {
            phase,
            start: SAMPLES.with(|samples| samples.borrow().is_some().then(Instant::now)),
            ok: false,
        }
    }

    pub(super) fn success(&mut self) {
        self.ok = true;
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        if let Some(start) = self.start {
            record(self.phase, nanos(start), self.ok);
        }
    }
}

pub(super) fn result<T, E>(phase: &'static str, f: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
    let mut timer = Timer::new(phase);
    let result = f();
    if result.is_ok() {
        timer.success();
    }
    result
}

/// Keep the original Connection destructor (including implicit rollback and
/// WAL close). Do not switch to close(), which would change error semantics.
pub(super) struct TimedConnection(Option<Connection>);

impl TimedConnection {
    pub(super) fn open(path: &Path) -> MetricsResult<Self> {
        result("open", || super::open_connection(path)).map(|c| Self(Some(c)))
    }

    pub(super) fn get(&self) -> &Connection {
        self.0.as_ref().expect("live metrics connection")
    }
}

impl Drop for TimedConnection {
    fn drop(&mut self) {
        let mut timer = Timer::new("close");
        drop(self.0.take());
        // Connection::drop does not return a close status.
        timer.success();
    }
}

pub(super) fn caller_wait(source: &'static str, items: usize, submitted: Option<Instant>, ok: bool) {
    if let Some(start) = submitted.filter(|_| metrics_timing_enabled()) {
        tracing::debug!(
            target: "bamboo.metrics_sqlite",
            phase = "caller_wait", origin = source, items,
            elapsed_ns = nanos(start), ok, "metrics timing"
        );
    }
}
