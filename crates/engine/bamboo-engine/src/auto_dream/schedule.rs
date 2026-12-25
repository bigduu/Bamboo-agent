use super::{MemoryMaintenanceAdmission, DREAM_TRACING_TARGET, EMPTY_REPLY, EXTRACTION_STALLED};
use std::{future::Future, time::Duration};

/// One series per scheduled task. Idle ticks and manual calls do not enter the totals.
#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct Totals {
    completed: u64,
    failed: u64,
    empty_reply: u64,
    stalled: u64,
}

pub(super) async fn run<T, F>(
    admission: &MemoryMaintenanceAdmission,
    period: Duration,
    mut pass: impl FnMut() -> F,
) -> Totals
where
    F: Future<Output = Result<Option<T>, String>>,
{
    const PAUSE_AFTER: u32 = 5;
    const MAX_COOLDOWN_INTERVALS: u32 = 16;

    let mut ticker = tokio::time::interval(period);
    let mut totals = Totals::default();
    let mut failures = 0_u32;
    let mut intervals = 1;
    while let Some(tick) = admission.while_running(ticker.tick()).await {
        let Some(permit) = admission.enter().await else {
            break;
        };
        let result = pass().await;
        drop(permit);
        let outcome = match result {
            Ok(Some(_)) => {
                failures = 0;
                intervals = 1;
                totals.completed += 1;
                Some("completed")
            }
            // Disabled or idle passes tell us nothing about recovery.
            Ok(None) => None,
            Err(error) => {
                failures = failures.saturating_add(1);
                if failures >= PAUSE_AFTER {
                    intervals = (intervals * 2).min(MAX_COOLDOWN_INTERVALS);
                }
                // Only the two exact local outcomes are deferred. Keep incomplete
                // sources pending and apply the same cooldown as other failures.
                match error.as_str() {
                    EMPTY_REPLY => {
                        totals.empty_reply += 1;
                        Some("deferred_empty_reply")
                    }
                    EXTRACTION_STALLED => {
                        totals.stalled += 1;
                        Some("deferred_no_progress")
                    }
                    _ => {
                        totals.failed += 1;
                        tracing::warn!(
                            target: DREAM_TRACING_TARGET,
                            event = "run_failed",
                            consecutive_failures = failures,
                            retry_intervals = intervals,
                            "[auto_dream] run failed: {}",
                            error
                        );
                        Some("failed")
                    }
                }
            }
        };
        if let Some(outcome) = outcome {
            tracing::info!(
                target: DREAM_TRACING_TARGET,
                event = "scheduled_run_outcome",
                outcome,
                completed_total = totals.completed,
                failed_total = totals.failed,
                deferred_empty_reply_total = totals.empty_reply,
                deferred_no_progress_total = totals.stalled,
                consecutive_unsuccessful = failures,
                retry_intervals = intervals,
                "Scheduled Dream outcome"
            );
        }
        // Measure cooldown from completion. Missed ticks during a slow pass
        // must not turn into back-to-back model calls.
        if intervals > 1 || tick.elapsed() >= period {
            ticker.reset_after(period.saturating_mul(intervals));
        }
    }
    totals
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Instant;
    use tokio_util::sync::CancellationToken;

    #[tokio::test(start_paused = true)]
    async fn failed_probes_back_off_until_a_completed_run() {
        let host = CancellationToken::new();
        let admission = MemoryMaintenanceAdmission::for_host(&host);
        let period = Duration::from_secs(60);
        let mut times = Vec::new();
        let totals = run(&admission, period, || {
            times.push(Instant::now());
            let result = match times.len() {
                6 => Ok(None),
                11 => Ok(Some(())),
                13 => {
                    host.cancel();
                    Ok(None)
                }
                1..=5 => Err(EMPTY_REPLY.to_owned()),
                7..=10 => Err(EXTRACTION_STALLED.to_owned()),
                _ => Err(format!("provider failed: {EMPTY_REPLY}")),
            };
            std::future::ready(result)
        })
        .await;
        assert_eq!(
            totals,
            Totals {
                completed: 1,
                failed: 1,
                empty_reply: 5,
                stalled: 4
            }
        );
        let delays: Vec<_> = times.windows(2).map(|w| (w[1] - w[0]).as_secs()).collect();
        assert_eq!(
            delays,
            [1, 1, 1, 1, 2, 2, 4, 8, 16, 16, 1, 1].map(|n| n * period.as_secs())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_failure_cannot_queue_catch_up_passes() {
        let host = CancellationToken::new();
        let admission = MemoryMaintenanceAdmission::for_host(&host);
        let period = Duration::from_secs(60);
        let mut calls = 0;
        let start = Instant::now();
        run(&admission, period, || {
            calls += 1;
            let first = calls == 1;
            if !first {
                host.cancel();
            }
            async move {
                if first {
                    tokio::time::sleep(period * 3).await;
                }
                Err::<Option<()>, _>("slow failure".to_owned())
            }
        })
        .await;
        assert_eq!(calls, 2);
        assert_eq!(start.elapsed().as_secs(), 240);
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_releases_admission_and_stops_on_shutdown() {
        let host = CancellationToken::new();
        let admission = MemoryMaintenanceAdmission::for_host(&host);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let task = run(&admission, Duration::from_secs(60), || {
            tx.send(()).unwrap();
            std::future::ready(Err::<Option<()>, _>("failure".to_owned()))
        });
        let shutdown = async {
            for _ in 0..5 {
                rx.recv().await.unwrap();
            }
            let hold = admission.try_hold_for_update().unwrap().unwrap();
            let start = Instant::now();
            host.cancel();
            drop(hold);
            start
        };
        let (_, stopped) = tokio::join!(task, shutdown);
        assert!(stopped.elapsed().is_zero());
        assert!(rx.try_recv().is_err());
    }
}
