//! Limit optional review overhead without deciding that the user's work is done.
//! Charge actual State First Chat requests, never projections, tool output text,
//! elapsed process time or caller-supplied command counts.
use super::{ExecCommandScope, State};
use crate::tools::exec_command::recovery::Frame;

// Require sustained *and* expensive reuse. Short work and cheap control
// messages should never cause a cache reset. A different complete candidate
// inventory gets a fresh allowance, subject to the invocation-wide cap.
const STREAMS: usize = 12;
const INPUT_BYTES: usize = 512 * 1024;
const MAX_ARCHIVES: usize = 2;

#[derive(Default, serde::Serialize)]
pub(super) struct Budget {
    #[serde(skip)]
    version: Option<Frame>,
    #[serde(skip)]
    attempted: bool,
    stable_streams: usize,
    stable_bytes: usize,
    peak_streams: usize,
    pressured_streams: usize,
    archives: usize,
    archive_attempts: usize,
    limited_rounds: usize,
}

impl Budget {
    fn active(&self, frame: &Frame) -> bool {
        frame.has_output()
            && self
                .version
                .as_ref()
                .is_some_and(|old| old.epoch() == frame.epoch())
            && self.stable_streams >= STREAMS
            && self.stable_bytes >= INPUT_BYTES
    }

    fn charge(&mut self, frame: Frame, bytes: usize) {
        if bytes == 0 || !frame.has_output() {
            return;
        }
        if self.active(&frame) {
            self.pressured_streams = self.pressured_streams.saturating_add(1);
        }
        if self
            .version
            .as_ref()
            .is_none_or(|previous| previous.epoch() != frame.epoch())
        {
            self.version = Some(frame);
            self.stable_streams = 0;
            self.stable_bytes = 0;
            self.attempted = false;
        }
        self.stable_streams = self.stable_streams.saturating_add(1);
        self.stable_bytes = self.stable_bytes.saturating_add(bytes);
        self.peak_streams = self.peak_streams.max(self.stable_streams);
    }

    fn can_archive(&self) -> bool {
        !self.attempted && self.archive_attempts < MAX_ARCHIVES
    }

    fn claim(&mut self) -> bool {
        if !self.can_archive() {
            return false;
        }
        self.attempted = true;
        self.archive_attempts += 1;
        true
    }
}

impl State {
    fn pressured(&self, session: &str) -> bool {
        self.tracked(session)
            && self
                .recovery
                .as_ref()
                .and_then(|r| r.frame())
                .is_some_and(|frame| self.review_budget.active(&frame))
    }
}

impl ExecCommandScope {
    pub fn record_review_stream(&self, session: &str, epoch: u64, bytes: usize) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.tracked(session) {
            if let Some(frame) = state
                .recovery
                .as_ref()
                .and_then(|r| r.frame())
                .filter(|f| f.epoch() == epoch)
            {
                state.review_budget.charge(frame, bytes);
            }
        }
    }

    pub fn review_pressure(&self, session: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pressured(session)
    }

    /// Only the owning loop calls this, once per eligible ordinary round.
    /// Do not cancel a decision already owed by the next foreground command.
    pub fn suppress_optional_review(&self, session: &str) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !state.pressured(session) || state.verification.pending() {
            return false;
        }
        // Fresh counterevidence can be recorded after a successful exit.
        // Arm it before deciding whether this round is merely optional.
        state.course.arm();
        if state.course.awaiting_change() {
            return false;
        }
        state.review_budget.limited_rounds = state.review_budget.limited_rounds.saturating_add(1);
        true
    }

    pub fn review_archive_due(&self, session: &str) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.review_budget.can_archive() && state.pressured(session)
    }

    /// Limit expensive speculative projection even if a cheaper request
    /// proves impossible. A durable commit is counted separately.
    pub fn claim_review_archive(&self, session: &str) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.pressured(session) && state.review_budget.claim()
    }

    pub fn review_archive_committed(&self, session: &str) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.tracked(session) {
            state.review_budget.archives += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::exec_command::recovery::sample_frame;

    #[test]
    fn review_requires_sustained_cost_and_limits_failed_plans() {
        let mut budget = Budget::default();
        let frame = sample_frame();
        budget.charge(frame.clone(), usize::MAX);
        assert!(!budget.active(&frame));
        for _ in 1..STREAMS {
            budget.charge(frame.clone(), 1);
        }
        assert!(budget.active(&frame));
        assert!(budget.can_archive());
        assert_eq!(budget.pressured_streams, 0);
        assert!(budget.claim());
        assert!(!budget.claim());
        budget.charge(frame.clone(), 8);
        assert_eq!(budget.stable_bytes, usize::MAX);
        assert_eq!(budget.pressured_streams, 1);
        assert!(!budget.can_archive());
        assert_eq!(budget.archive_attempts, 1);
        assert_eq!(budget.archives, 0);
    }

    #[test]
    fn cheap_streams_alone_never_force_an_archive() {
        let mut budget = Budget::default();
        for _ in 0..STREAMS * 2 {
            budget.charge(sample_frame(), 128);
        }
        assert!(!budget.active(&sample_frame()));
    }
}
