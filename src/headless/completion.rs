//! Resolve the saved state and drain command owners exactly once after all
//! execution segments. An interruption and a runner error can coexist.
use super::{before_stop, RunStatus, StreamResult};
use bamboo_engine::session_activation::HeadlessRun;
use std::{future::Future, time::Instant};

#[derive(Default)]
pub(super) struct Completion {
    pub(super) error: Option<String>,
    interruption: Option<RunStatus>,
    pub(super) stopping_since: Option<Instant>,
}

impl Completion {
    pub(super) fn stopped(&self) -> bool {
        self.interruption.is_some() || self.error.is_some()
    }

    pub(super) fn interrupt(&mut self, expired: bool) {
        // A later cancellation event must not replace the deadline that caused it.
        self.interruption.get_or_insert(if expired {
            RunStatus::TimedOut
        } else {
            RunStatus::Cancelled
        });
    }

    /// Give the exact runner time to finish persisting events and usage.
    /// Subsequent error or cancellation frames do not restart the grace period.
    pub(super) fn start_drain(&mut self, invocation: &HeadlessRun) {
        self.stopping_since.get_or_insert_with(Instant::now);
        invocation.cancel();
    }

    fn reconcile(&mut self, saved: Option<RunStatus>) {
        match saved {
            Some(RunStatus::Cancelled) => self.interrupt(false),
            Some(RunStatus::Paused) if !self.stopped() => {
                self.interruption = Some(RunStatus::Paused);
                self.error = Some("run paused for input or approval in the saved session".into());
            }
            _ => {}
        }
    }

    pub(super) async fn finish(
        mut self,
        invocation: &HeadlessRun,
        saved: Option<RunStatus>,
        stop: impl Future<Output = bool>,
        timeout_secs: Option<u64>,
        terminal: &mut StreamResult,
    ) -> (Option<RunStatus>, Result<(), String>) {
        self.reconcile(saved);
        if !self.stopped() {
            // The original cancellation and deadline still apply during cleanup.
            match before_stop(stop, invocation.finish_transient_commands()).await {
                Ok(true) => {}
                Ok(false) => {
                    terminal.cleanup_unconfirmed = true;
                    self.error = Some("transient command cleanup unconfirmed".into());
                }
                Err(expired) => self.interrupt(expired),
            }
        }
        match self.interruption {
            Some(RunStatus::TimedOut) => {
                self.error = Some(format!(
                    "timed out after {}s (cancelled)",
                    timeout_secs.unwrap_or_default()
                ));
            }
            Some(RunStatus::Cancelled) if self.error.is_none() => {
                self.error = Some("run cancelled".into());
            }
            _ => {}
        }
        if let Some(message) = &mut self.error {
            invocation.cancel();
            if !invocation.drain_commands().await || invocation.active() {
                terminal.cleanup_unconfirmed = true;
                message.push_str("; runner or command cleanup unconfirmed");
            }
        }
        if let Some(artifacts) = terminal.artifacts.as_mut() {
            artifacts.record_acceptance_review(
                invocation.acceptance_guidance_after_commands(),
                invocation.acceptance_review_after_commands(),
                invocation.assumption_summary(),
            );
        }
        (self.interruption, self.error.map_or(Ok(()), Err))
    }
}
