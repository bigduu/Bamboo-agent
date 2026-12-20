//! A progressing copy may outlive the idle window. The elapsed time of
//! blocked syscalls still counts against both the idle and absolute limits.
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bamboo_engine::config::RunDeadline;
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::Staging;

const MAX_IDLE: Duration = Duration::from_secs(15);
const MAX_CAPTURE: Duration = Duration::from_secs(120);
const STOP_GRACE: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Captured,
    Failed,
    Cancelled,
    RunDeadline,
    BudgetExceeded,
    Stalled,
}

impl Outcome {
    fn error(self) -> io::Error {
        match self {
            Self::Cancelled => {
                io::Error::new(io::ErrorKind::Interrupted, "input capture cancelled")
            }
            Self::RunDeadline => io::Error::new(
                io::ErrorKind::TimedOut,
                "run deadline reached during input capture",
            ),
            Self::BudgetExceeded => {
                io::Error::new(io::ErrorKind::TimedOut, "input capture budget exhausted")
            }
            Self::Stalled => io::Error::new(
                io::ErrorKind::TimedOut,
                "input capture made no progress for 15 seconds",
            ),
            _ => io::Error::other("input capture failed"),
        }
    }
}

#[derive(Serialize)]
pub(in crate::headless) struct CaptureReport {
    outcome: Outcome,
    elapsed_ms: u64,
    idle_ms: u64,
    budget_ms: u64,
    sync_ms: u64,
    files: usize,
    bytes: u64,
    cleanup_pending: bool,
    worker_pending: bool,
}

impl CaptureReport {
    pub(super) fn publication_failed(&mut self) {
        if self.outcome == Outcome::Captured {
            self.outcome = Outcome::Failed;
        }
    }

    pub(in crate::headless) fn failure_kind(&self) -> Option<&'static str> {
        match self.outcome {
            Outcome::Captured => None,
            Outcome::Failed => Some("input_capture_error"),
            Outcome::Cancelled => Some("input_capture_cancelled"),
            Outcome::RunDeadline => Some("run_timeout"),
            Outcome::BudgetExceeded => Some("input_capture_budget_exceeded"),
            Outcome::Stalled => Some("input_capture_stalled"),
        }
    }

    pub(super) fn termination(&self) -> Option<crate::headless::RunStatus> {
        use crate::headless::RunStatus;
        match self.outcome {
            Outcome::Cancelled => Some(RunStatus::Cancelled),
            Outcome::RunDeadline => Some(RunStatus::TimedOut),
            _ => None,
        }
    }
}

#[derive(Default)]
struct Progress {
    last: Duration,
    bytes: u64,
    files: usize,
    sync: Duration,
    syncing_since: Option<Duration>,
}

impl Progress {
    fn remaining(&self, elapsed: Duration, limit: Duration) -> Result<Duration, Outcome> {
        let hard = limit.saturating_sub(elapsed);
        let idle = MAX_IDLE.saturating_sub(elapsed.saturating_sub(self.last));
        if hard.is_zero() {
            Err(Outcome::BudgetExceeded)
        } else if idle.is_zero() {
            Err(Outcome::Stalled)
        } else {
            Ok(hard.min(idle))
        }
    }
}

pub(super) struct Budget {
    start: Instant,
    limit: Duration,
    deadline: Option<RunDeadline>,
    token: CancellationToken,
    progress: Mutex<Progress>,
    staging: Mutex<Option<Staging>>,
}

// If the prompt future itself is dropped, revoke the worker's create
// permission before removing the directories. The worker has no cleanup duty.
struct Waiter(Arc<Budget>);

impl Drop for Waiter {
    fn drop(&mut self) {
        self.0.token.cancel();
        drop(self.0.take_staging());
    }
}

impl Budget {
    pub(super) fn new(cancellation: &CancellationToken, deadline: Option<RunDeadline>) -> Self {
        let start = Instant::now();
        // Leave three quarters of the remaining run for execution and delivery.
        let limit = deadline.map_or(MAX_CAPTURE, |d| (d.remaining() / 4).min(MAX_CAPTURE));
        Self {
            start,
            limit,
            deadline,
            token: cancellation.child_token(),
            progress: Mutex::default(),
            staging: Mutex::new(Some(Staging::default())),
        }
    }

    // Directory and file creation cannot race removal. Never take this
    // lock for reads, writes, sync calls or directory traversal.
    pub(super) fn create<T>(
        &self,
        operation: impl FnOnce(&mut Staging) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut staging = self.staging.lock().unwrap_or_else(|e| e.into_inner());
        self.check()?;
        let roots = staging
            .as_mut()
            .ok_or_else(|| io::Error::other("input staging closed"))?;
        operation(roots)
    }

    pub(super) fn take_staging(&self) -> Staging {
        self.staging
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .unwrap_or_default()
    }

    fn progress(&self) -> std::sync::MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn remaining(&self, progress: &Progress, elapsed: Duration) -> Result<Duration, Outcome> {
        if self.token.is_cancelled() {
            return Err(Outcome::Cancelled);
        }
        if self.deadline.is_some_and(|d| d.remaining().is_zero()) {
            return Err(Outcome::RunDeadline);
        }
        progress.remaining(elapsed, self.limit)
    }

    fn next(&self) -> Result<Duration, Outcome> {
        self.remaining(&self.progress(), self.start.elapsed())
    }

    pub(super) fn check(&self) -> io::Result<()> {
        self.next().map(|_| ()).map_err(Outcome::error)
    }

    pub(super) fn copied(&self, bytes: usize) -> io::Result<()> {
        self.copied_at(bytes, self.start.elapsed())
    }

    fn copied_at(&self, bytes: usize, now: Duration) -> io::Result<()> {
        let mut p = self.progress();
        // A syscall returning after expiry must not revive a stopped capture.
        self.remaining(&p, now).map_err(Outcome::error)?;
        if bytes > 0 {
            p.bytes += bytes as u64;
            p.last = now;
        }
        Ok(())
    }

    pub(super) fn sync_file(&self, sync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        self.check()?;
        let start = self.start.elapsed();
        self.progress().syncing_since = Some(start);
        let result = sync();
        let mut p = self.progress();
        let now = self.start.elapsed();
        p.syncing_since = None;
        p.sync += now.saturating_sub(start);
        self.remaining(&p, now).map_err(Outcome::error)?;
        result?;
        p.files += 1;
        p.last = now;
        Ok(())
    }

    fn report(&self, outcome: Outcome, worker_pending: bool) -> CaptureReport {
        let p = self.progress();
        let elapsed = self.start.elapsed();
        let sync = p.sync
            + p.syncing_since
                .map_or(Duration::ZERO, |t| elapsed.saturating_sub(t));
        CaptureReport {
            outcome,
            elapsed_ms: elapsed.as_millis() as u64,
            idle_ms: elapsed.saturating_sub(p.last).as_millis() as u64,
            budget_ms: self.limit.as_millis() as u64,
            sync_ms: sync.as_millis() as u64,
            files: p.files,
            bytes: p.bytes,
            cleanup_pending: false,
            worker_pending,
        }
    }

    async fn expiry(&self) -> Outcome {
        loop {
            match self.next() {
                Ok(delay) => tokio::time::sleep(delay).await,
                Err(outcome) => return outcome,
            }
        }
    }

    // A blocked sync may occupy the only blocking thread. Do not queue
    // cleanup behind it, or leave cleanup pending when the CLI exits.
    async fn cleanup(self: &Arc<Self>) -> bool {
        let (complete, done) = tokio::sync::oneshot::channel();
        let owner = self.clone();
        let thread = std::thread::Builder::new().spawn(move || {
            let _ = complete.send(owner.take_staging().cleanup());
        });
        match thread {
            Ok(_) => matches!(done.await, Ok(Ok(()))),
            Err(_) => self.take_staging().cleanup().is_ok(),
        }
    }

    // CLI errors can terminate the process without running background drops.
    // Reclaim the directory handles here even if a sync call is still blocked.
    pub(super) async fn run<T: Send + 'static>(
        self,
        operation: impl FnOnce(&Self) -> io::Result<T> + Send + 'static,
    ) -> (CaptureReport, io::Result<(T, Staging)>) {
        let clock = Arc::new(self);
        let _waiter = Waiter(clock.clone());
        let worker = clock.clone();
        let mut job = tokio::task::spawn_blocking(move || {
            worker.check()?;
            operation(&worker)
        });
        let (stop, error) = tokio::select! {
            biased;
            _ = clock.token.cancelled() => (Outcome::Cancelled, Outcome::Cancelled.error()),
            _ = tokio::signal::ctrl_c() => (Outcome::Cancelled, Outcome::Cancelled.error()),
            reason = clock.expiry() => (reason, reason.error()),
            value = &mut job => {
                match (clock.next(), value) {
                    (Err(reason), _) => (reason, reason.error()),
                    (Ok(_), Ok(Ok(result))) => return (
                        clock.report(Outcome::Captured, false),
                        Ok((result, clock.take_staging())),
                    ),
                    (Ok(_), Ok(Err(error))) => (Outcome::Failed, error),
                    (Ok(_), Err(_)) => (Outcome::Failed, io::Error::other("input protection worker failed")),
                }
            }
        };
        clock.token.cancel();
        job.abort();
        if !job.is_finished() {
            let _ = tokio::time::timeout(STOP_GRACE, &mut job).await;
        }
        let mut report = clock.report(stop, !job.is_finished());
        if !clock.cleanup().await {
            report.cleanup_pending = true;
            tracing::warn!("input capture cleanup unconfirmed");
        }
        (report, Err(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn successful_chunks_extend_only_idle_time_and_late_io_cannot_restart_it() {
        let clock = Budget::new(&CancellationToken::new(), None);
        assert_eq!(clock.limit, Duration::from_secs(120));
        // One large file, with each simulated write arriving before idle expiry.
        for seconds in (10..=110).step_by(10) {
            clock
                .copied_at(64 * 1024, Duration::from_secs(seconds))
                .unwrap();
        }
        assert_eq!(clock.progress().bytes, 11 * 64 * 1024);
        assert!(clock.copied_at(1, Duration::from_secs(120)).is_err());
        assert_eq!(clock.progress().last, Duration::from_secs(110));

        let idle = Budget::new(&CancellationToken::new(), None);
        idle.copied_at(10, Duration::from_secs(9)).unwrap();
        idle.copied_at(0, Duration::from_secs(20)).unwrap();
        assert_eq!(
            idle.progress()
                .remaining(Duration::from_secs(24), idle.limit),
            Err(Outcome::Stalled)
        );
        assert!(idle.copied_at(10, Duration::from_secs(25)).is_err());
        assert_eq!(idle.progress().bytes, 10);
    }

    #[test]
    fn short_runs_reserve_time_for_delivery_and_failed_sync_does_not_renew() {
        let clock = Budget::new(
            &CancellationToken::new(),
            Some(RunDeadline::new(Duration::from_secs(40))),
        );
        assert!(clock.limit <= Duration::from_secs(10));
        assert_eq!(
            clock
                .progress()
                .remaining(Duration::from_secs(10), clock.limit),
            Err(Outcome::BudgetExceeded)
        );
        clock.sync_file(|| Ok(())).unwrap();
        let before = clock.progress().last;
        assert!(clock
            .sync_file(|| Err(io::Error::other("sync failed")))
            .is_err());
        let p = clock.progress();
        assert_eq!(p.files, 1);
        assert_eq!(p.last, before);
    }

    #[tokio::test]
    async fn distinguish_run_expiry_from_capture_expiry_and_parent_cancel() {
        let parent = CancellationToken::new();
        let expired = Budget::new(&parent, Some(RunDeadline::new(Duration::ZERO)));
        let mut limited = Budget::new(&parent, None);
        limited.limit = Duration::ZERO;
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        for (clock, reason) in [
            (expired, Outcome::RunDeadline),
            (limited, Outcome::BudgetExceeded),
            (Budget::new(&cancelled, None), Outcome::Cancelled),
        ] {
            let (report, result) = clock.run(|_| Ok(())).await;
            assert!(result.is_err());
            assert_eq!(report.outcome, reason);
        }
        assert!(!parent.is_cancelled());
    }

    #[tokio::test]
    async fn cancellation_releases_admission_even_while_a_filesystem_operation_blocks() {
        let token = CancellationToken::new();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let (finished, stopped) = tokio::sync::oneshot::channel();
        let clock = Budget::new(&token, None);
        let task = tokio::spawn(clock.run(move |worker| {
            worker.copied(4096)?;
            let _ = started.send(());
            let _ = blocked.recv_timeout(Duration::from_secs(5));
            let _ = finished.send(worker.check().is_err());
            Ok(())
        }));
        tokio::time::timeout(Duration::from_secs(3), ready)
            .await
            .unwrap()
            .unwrap();
        token.cancel();
        let (report, result) = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err());
        assert_eq!(report.outcome, Outcome::Cancelled);
        assert!(report.worker_pending);
        assert!(!report.cleanup_pending);
        assert_eq!(report.bytes, 4096);
        release.send(()).unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(2), stopped)
            .await
            .unwrap()
            .unwrap());
    }
}
