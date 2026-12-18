//! Session-scoped backoff and transient decisions for optional compaction.
//! Only the active turn owns the plan and the right to checkpoint it.
use super::{ContextCompaction, ContextCompactions};
use bamboo_config::ContextManagementStrategy;
use bamboo_domain::{Session, TokenBudget};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Reason {
    RetainedInput,
    AboveTarget,
    Deadline,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Dispatch {
    Checking,
    AwaitingChoice,
    Continuing,
    CannotFit,
    Unconfirmed,
}

/// Public receipt contains counts and bounded tags only. No session content,
/// prompt digests, provider errors, or model identities cross the interface.
#[derive(Clone, Serialize)]
pub struct Recovery {
    strategy: ContextManagementStrategy,
    phase: String,
    stage: String,
    reason: Reason,
    estimated_input_tokens: u32,
    input_limit: u32,
    trigger_tokens: u32,
    target_tokens: u32,
    retained_tokens: Option<u32>,
    projected_tokens: Option<u32>,
    elapsed_ms: u64,
    deferred: bool,
    dispatch: Dispatch,
    #[serde(skip)]
    round: Option<Arc<Mutex<Dispatch>>>,
    verified_input_tokens: Option<u32>,
    can_continue: bool,
    can_compress_less: bool,
    #[serde(skip)]
    user: Option<String>,
}

impl Recovery {
    pub(crate) fn new(
        session: &Session,
        strategy: ContextManagementStrategy,
        phase: &str,
        budget: &TokenBudget,
        input: u32,
        retained: Option<u32>,
    ) -> Self {
        let range = budget.compression_thresholds();
        Self {
            strategy,
            phase: phase.into(),
            stage: "planning".into(),
            reason: Reason::RetainedInput,
            estimated_input_tokens: input,
            input_limit: range.input_limit,
            trigger_tokens: range.trigger_tokens,
            target_tokens: range.target_tokens,
            retained_tokens: retained,
            projected_tokens: None,
            elapsed_ms: 0,
            deferred: false,
            dispatch: Dispatch::Unconfirmed,
            round: None,
            verified_input_tokens: None,
            can_continue: false,
            can_compress_less: false,
            user: latest_user(session),
        }
    }

    pub(crate) fn rejected(mut self, stage: &str, projected: u32) -> Self {
        self.stage = stage.into();
        self.reason = Reason::AboveTarget;
        self.projected_tokens = Some(projected);
        self
    }

    pub(super) fn refresh(&mut self) {
        if let Some(state) = &self.round {
            self.dispatch = *state.lock();
        }
    }

    pub(crate) fn material_saving(&self, projected: u32, original: u32) -> bool {
        projected > self.target_tokens
            && projected < self.trigger_tokens
            && projected < self.input_limit
            && u64::from(projected) * 10 <= u64::from(original) * 9
    }

    pub(super) fn ended(mut self) -> Self {
        self.can_continue = false;
        self.can_compress_less = false;
        if self.dispatch == Dispatch::AwaitingChoice {
            self.dispatch = Dispatch::Unconfirmed;
        }
        self
    }
}

fn latest_user(session: &Session) -> Option<String> {
    session
        .messages
        .iter()
        .rev()
        .find(|m| {
            m.role == bamboo_domain::Role::User && !bamboo_domain::is_system_resume_message(m)
        })
        .map(|m| m.id.clone())
}

#[derive(Clone)]
pub(crate) struct Pressure {
    key: u64,
    pub(crate) diagnostic: Recovery,
    at: Instant,
}

#[derive(Clone, Default)]
pub(super) struct PressureHistory(Arc<Mutex<HashMap<String, Pressure>>>);

impl Pressure {
    pub(crate) fn new(key: u64, diagnostic: Recovery) -> Self {
        Self {
            key,
            diagnostic,
            at: Instant::now(),
        }
    }

    // Only a cost throttle, never an admission, cache or archive decision.
    // Compare against the original failure, so gradual growth eventually
    // escapes the band. A skip never extends the five-minute interval.
    fn same(&self, current: &Self) -> bool {
        let a = &self.diagnostic;
        let b = &current.diagnostic;
        let tolerance = (a.input_limit / 100).max(1);
        self.key == current.key
            && self.at.elapsed() < Duration::from_secs(300)
            && b.estimated_input_tokens < b.input_limit
            && a.strategy == b.strategy
            && a.target_tokens == b.target_tokens
            && a.input_limit == b.input_limit
            && a.trigger_tokens == b.trigger_tokens
            && a.estimated_input_tokens.abs_diff(b.estimated_input_tokens) < tolerance
            && a.retained_tokens
                .zip(b.retained_tokens)
                .is_some_and(|(x, y)| x.abs_diff(y) < tolerance)
    }
}

impl ContextCompactions {
    pub(crate) fn deferred(&self, session: &Session, current: &Pressure) -> Option<Recovery> {
        let mut entries = self.pressure.0.lock();
        let previous = entries.get(&session.id)?;
        if !previous.same(current) {
            entries.remove(&session.id);
            return None;
        }
        let mut deferred = current.diagnostic.clone();
        deferred.reason = previous.diagnostic.reason;
        deferred.stage = previous.diagnostic.stage.clone();
        deferred.deferred = true;
        deferred.projected_tokens = None;
        // Preserve the measured rejection through a second preparation
        // of the same turn. A new suffix has no verified projection.
        if previous.diagnostic.user == deferred.user
            && previous.diagnostic.estimated_input_tokens == deferred.estimated_input_tokens
            && previous.diagnostic.retained_tokens == deferred.retained_tokens
        {
            deferred.projected_tokens = previous.diagnostic.projected_tokens;
        }
        Some(deferred)
    }

    pub(crate) fn remember(&self, session: &Session, mut pressure: Pressure, diagnostic: Recovery) {
        let mut entries = self.pressure.0.lock();
        if entries.len() >= 128 {
            if let Some(oldest) = entries
                .iter()
                .min_by_key(|(_, v)| v.at)
                .map(|(k, _)| k.clone())
            {
                entries.remove(&oldest);
            }
        }
        pressure.diagnostic = diagnostic;
        pressure.at = Instant::now();
        entries.insert(session.id.clone(), pressure);
    }
}

/// Request safety belongs to the provider round, including any late refit.
/// A transient receipt can observe the decision even after its writer exits.
/// Neither receipt publication nor cache eviction controls a dispatch.
#[derive(Default)]
pub(crate) struct RoundSummaryDeadline {
    pub(crate) deadline: std::sync::OnceLock<tokio::time::Instant>,
    protected: std::sync::OnceLock<Arc<Mutex<Dispatch>>>,
    // A decision can protect input before it times out. Keep the actual
    // interruption independent of the optional receipt and the clock.
    timed_out: std::sync::OnceLock<()>,
}

impl RoundSummaryDeadline {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn protect(&self) {
        self.protected
            .get_or_init(|| Arc::new(Mutex::new(Dispatch::Checking)));
    }

    pub(crate) fn protect_after_timeout(&self) {
        self.protect();
        self.timed_out.get_or_init(|| ());
    }

    pub(crate) fn summary_timed_out(&self) -> bool {
        self.timed_out.get().is_some()
    }

    pub(crate) fn track(&self, mut diagnostic: Recovery) -> Recovery {
        if diagnostic.phase == "pre-turn" {
            self.protect();
            diagnostic.round = self.protected.get().cloned();
        }
        diagnostic
    }

    pub(crate) fn requires_intact_input(&self) -> bool {
        self.protected.get().is_some()
    }

    pub(crate) fn finish(&self, outcome: Dispatch) {
        if let Some(state) = self.protected.get() {
            let mut dispatch = state.lock();
            if *dispatch == Dispatch::Checking {
                *dispatch = outcome;
            }
        }
    }
}

impl Drop for RoundSummaryDeadline {
    fn drop(&mut self) {
        self.finish(Dispatch::Unconfirmed);
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryAction {
    Watch,
    Continue,
    CompressLess,
}

#[derive(Default)]
pub(super) struct TurnDecision {
    observing: bool,
    send: Option<oneshot::Sender<RecoveryAction>>,
}

impl ContextCompaction {
    pub(crate) fn diagnostic(&self, mut diagnostic: Recovery) {
        diagnostic.elapsed_ms = self.started.elapsed().as_millis() as u64;
        *self.recovery.lock() = Some(diagnostic);
    }

    pub(crate) fn arm_deadline(&self, diagnostic: Recovery) {
        *self.deadline_context.lock() = Some(diagnostic);
    }

    pub(crate) fn timed_out(
        &self,
        stage: &str,
        elapsed_ms: u64,
        round: Option<&RoundSummaryDeadline>,
    ) {
        let Some(mut diagnostic) = self.deadline_context.lock().take() else {
            return;
        };
        if self.background {
            diagnostic.phase = "background".into();
            diagnostic.dispatch = Dispatch::Unconfirmed;
        }
        if let Some(round) = round {
            diagnostic = round.track(diagnostic);
        }
        diagnostic.reason = Reason::Deadline;
        diagnostic.stage = stage.into();
        diagnostic.elapsed_ms = elapsed_ms;
        *self.recovery.lock() = Some(diagnostic);
    }

    pub(super) fn can_watch(&self) -> bool {
        self.supervisor.is_some()
            && !self.background
            && self.manual_cancel.is_none()
            && self
                .deadline_context
                .lock()
                .as_ref()
                .is_some_and(|d| d.phase == "pre-turn")
            && matches!(
                self.state.lock().1,
                super::CompactionPhase::Summarizing { .. } | super::CompactionPhase::Merging { .. }
            )
    }

    pub(crate) fn watched(&self) -> bool {
        self.decision.lock().observing
    }

    pub(crate) fn offer(
        &self,
        mut diagnostic: Recovery,
        verified_input: u32,
    ) -> oneshot::Receiver<RecoveryAction> {
        let mut choice = self.decision.lock();
        let (tx, rx) = oneshot::channel();
        diagnostic.verified_input_tokens = Some(verified_input);
        diagnostic.can_continue = verified_input <= diagnostic.input_limit;
        diagnostic.can_compress_less = true;
        diagnostic.dispatch = Dispatch::AwaitingChoice;
        self.diagnostic(diagnostic);
        choice.send = Some(tx);
        rx
    }

    pub(crate) fn stop_offer(&self) {
        self.decision.lock().send.take();
        *self.recovery.lock() = None;
    }

    pub(crate) fn respond(&self, session: &Session, action: RecoveryAction) -> bool {
        if self.supervisor.is_none()
            || self.supervisor != session.supervisor_incarnation_id()
            || self.background
            || self.manual_cancel.is_some()
            || self.created_at != session.created_at
            || self.conversation_revision != session.conversation_revision()
            || self.base_event.as_deref()
                != session.compression_events.last().map(|e| e.id.as_str())
        {
            return false;
        }
        let mut choice = self.decision.lock();
        if action == RecoveryAction::Watch {
            if !self.can_watch() {
                return false;
            }
            choice.observing = true;
            return true;
        }
        let mut diagnostic = self.recovery.lock();
        let Some(diagnostic) = diagnostic.as_mut() else {
            return false;
        };
        if diagnostic.dispatch != Dispatch::AwaitingChoice
            || !diagnostic.can_compress_less
            || (action == RecoveryAction::Continue && !diagnostic.can_continue)
        {
            return false;
        }
        diagnostic.can_compress_less = false;
        diagnostic.can_continue = false;
        choice
            .send
            .take()
            .is_some_and(|send| send.send(action).is_ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::BudgetStrategy;
    fn fixture() -> (Session, Pressure) {
        let session = Session::new("pressure", "test");
        let budget = TokenBudget::with_safety_margin(100_000, 1_000, BudgetStrategy::default(), 0);
        let diagnostic = Recovery::new(
            &session,
            ContextManagementStrategy::Summary,
            "pre-turn",
            &budget,
            85_000,
            Some(12_000),
        )
        .rejected("projection", 45_000);
        (session, Pressure::new(123, diagnostic))
    }

    #[test]
    fn only_meaningful_progress_can_be_offered_for_the_current_turn() {
        let (_, p) = fixture();
        let d = p.diagnostic;
        assert!(d.material_saving(45_000, 85_000));
        assert!(!d.material_saving(45_000, 35_000));
        assert!(!d.material_saving(12_000, 85_000));
        assert!(!d.material_saving(79_900, 85_000));
        assert!(!d.material_saving(d.input_limit, 85_000));
        assert!(!d.material_saving(d.trigger_tokens, 85_000));
    }

    #[test]
    fn round_retains_safety_without_a_published_receipt_and_finishes_interrupted_checks() {
        let (session, p) = fixture();
        let registry = ContextCompactions::default();
        let attempt = registry.begin(&session);
        {
            let round = RoundSummaryDeadline::new();
            attempt.diagnostic(round.track(p.diagnostic));
            attempt.record_outcome("skipped");
            assert!(registry.last(&session).is_none());
            assert!(round.requires_intact_input());
        }
        drop(attempt);
        let status = serde_json::to_value(registry.last(&session)).unwrap();
        assert_eq!(status["recovery"]["dispatch"], "unconfirmed");
    }

    #[test]
    fn pressure_is_bounded_session_local_and_compared_to_the_original_failure() {
        let (session, p) = fixture();
        let registry = ContextCompactions::default();
        registry.remember(&session, p.clone(), p.diagnostic.clone());
        let mut current = p.clone();
        current.diagnostic.estimated_input_tokens += 40;
        current.diagnostic.retained_tokens = Some(12_020);
        let receipt = registry.deferred(&session, &current).unwrap();
        assert!(receipt.deferred);
        assert!(!receipt.can_continue && !receipt.can_compress_less);
        assert_eq!(receipt.projected_tokens, None);
        let other = Session::new("other", "test");
        assert!(registry.deferred(&other, &current).is_none());
        assert!(registry.deferred(&session, &current).is_some());
        current.diagnostic.estimated_input_tokens += 2_000;
        assert!(registry.deferred(&session, &current).is_none());
        let mut other_route = p.clone();
        other_route.key += 1;
        assert!(!p.same(&other_route));
        let mut changed = p.clone();
        changed.diagnostic.retained_tokens = Some(5_000);
        assert!(!p.same(&changed));
        changed = p.clone();
        changed.diagnostic.estimated_input_tokens = p.diagnostic.input_limit;
        assert!(!p.same(&changed));
        let mut expired = p.clone();
        expired.at -= Duration::from_secs(301);
        assert!(!expired.same(&p));
    }
}
