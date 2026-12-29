use super::{
    continuous_request_retries, initial_request_limits, live_bootstrap, single_attempt_required,
    Arc, AtomicBool, AttemptObservation, Duration, InitialHttpRetryObserver, InitialResponse,
    Instant, LLMError, Mutex, Ordering, RequestStopReason, RetryAttempt, RetryConfig, StatusCode,
    INITIAL_HTTP_RETRY_OBSERVER,
};
use std::sync::atomic::AtomicU32;

/// One Anthropic call, including reasoning/tool-choice compatibility fallbacks.
/// Atomic counting keeps borrowed policy futures Send without spawning work.
pub(crate) struct InitialRequestBudget {
    pub(super) observer: Option<Arc<InitialHttpRetryObserver>>,
    pub(super) gateway: crate::magpie::Snapshot,
    pub(super) attempts: AtomicU32,
    pub(super) max_attempts: u32,
    pub(super) continuous: bool,
    pub(super) started: Instant,
    pub(super) deadline: Instant,
    pub(super) attempt_timeout: Duration,
    pub(super) diagnostic_id: uuid::Uuid,
    pub(super) session_hash: Option<String>,
    pub(super) latest: Mutex<Option<AttemptObservation>>,
    live_continuous: AtomicBool,
    pub(super) live_gate: Mutex<Option<bamboo_domain::AdmissionGate>>,
    live_candidate: Mutex<Option<live_bootstrap::Candidate>>,
    pub(super) deferred_terminal: Mutex<Option<AttemptObservation>>,
}

impl InitialRequestBudget {
    pub(crate) fn new(config: &RetryConfig) -> Self {
        let started = Instant::now();
        // One snapshot: the budget and the headers deadline must come from the
        // same policy generation as each other.
        let limits = initial_request_limits();
        Self {
            observer: INITIAL_HTTP_RETRY_OBSERVER.try_with(Arc::clone).ok(),
            gateway: crate::magpie::Snapshot::capture(),
            attempts: AtomicU32::new(0),
            max_attempts: if single_attempt_required() {
                1
            } else {
                config.max_attempts.max(1)
            },
            continuous: continuous_request_retries(),
            started,
            deadline: started + limits.total_budget,
            attempt_timeout: limits.attempt_timeout,
            diagnostic_id: uuid::Uuid::new_v4(),
            session_hash: None,
            latest: Mutex::new(None),
            live_continuous: AtomicBool::new(false),
            live_gate: Mutex::new(None),
            live_candidate: Mutex::new(None),
            deferred_terminal: Mutex::new(None),
        }
    }

    pub(super) fn is_continuous(&self) -> bool {
        self.continuous || self.live_continuous.load(Ordering::Acquire)
    }

    pub(super) fn attempts_exhausted(&self) -> bool {
        !self.is_continuous() && self.attempts.load(Ordering::Relaxed) >= self.max_attempts
    }

    pub(super) fn begin_attempt(
        &self,
        started: Instant,
    ) -> Result<Instant, (RequestStopReason, &'static str)> {
        if !self.is_continuous() && started >= self.deadline {
            return Err((
                RequestStopReason::TimeBudgetExhausted,
                "request deadline exceeded",
            ));
        }
        let previous_attempt = self
            .attempts
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |attempts| {
                (self.is_continuous() || attempts < self.max_attempts)
                    .then_some(attempts.saturating_add(1))
            })
            .map_err(|_| {
                (
                    RequestStopReason::AttemptsExhausted,
                    "request attempt limit reached",
                )
            })?;
        let mut start = self.observation(started, "send_headers", "none", None);
        // Compatibility fallbacks also increment attempts, but have no scheduled delay.
        if previous_attempt > 0 {
            let previous = self
                .latest
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map(|previous| &previous.diagnostic)
                .filter(|d| d.attempt == previous_attempt)
                .map(|d| (d.event, d.retry_delay_ms));
            if let Some(("retry_scheduled" | "retry_waiting", delay)) = previous {
                super::scope::retry_started();
                start.diagnostic.retry_delay_ms = delay;
            }
        }
        self.record(start);
        let deadline = started + self.attempt_timeout;
        Ok(if self.is_continuous() {
            deadline
        } else {
            self.deadline.min(deadline)
        })
    }

    pub(super) async fn accept_live_retry(&self, config: &RetryConfig) -> bool {
        let candidate = self.live_candidate.lock().ok().and_then(|value| *value);
        let deferred = self
            .deferred_terminal
            .lock()
            .ok()
            .is_some_and(|value| value.is_some());
        if !deferred {
            return false;
        }
        let sender = INITIAL_HTTP_RETRY_OBSERVER
            .try_with(|observer| observer.take_live_offer_sender())
            .ok()
            .flatten();
        let accepted = match (sender, candidate) {
            (Some(sender), Some(candidate)) => {
                live_bootstrap::offer_and_wait(
                    sender,
                    candidate,
                    self.attempts.load(Ordering::Acquire),
                    config,
                    &self.live_gate,
                )
                .await
            }
            _ => false,
        };
        if accepted {
            if let Ok(mut observation) = self.deferred_terminal.lock() {
                *observation = None;
            }
            self.live_continuous.store(true, Ordering::Release);
        } else {
            self.flush_deferred_terminal();
        }
        accepted
    }

    pub(super) fn clear_live_candidate(&self) {
        if let Ok(mut candidate) = self.live_candidate.lock() {
            *candidate = None;
        }
    }

    pub(super) fn record_live_candidate(&self, retry_after: Option<Duration>) {
        if self.is_continuous() || single_attempt_required() {
            return;
        }
        let Some(not_before) = Instant::now().checked_add(retry_after.unwrap_or_default()) else {
            return;
        };
        if let Ok(mut candidate) = self.live_candidate.lock() {
            *candidate = Some(live_bootstrap::Candidate { not_before });
        }
    }

    pub(super) fn can_defer_terminal(&self, stop: RequestStopReason) -> bool {
        if self.is_continuous()
            || single_attempt_required()
            || !matches!(
                stop,
                RequestStopReason::AttemptsExhausted
                    | RequestStopReason::TimeBudgetExhausted
                    | RequestStopReason::RetryDelayExceedsBudget
            )
        {
            return false;
        }
        let candidate = self
            .live_candidate
            .lock()
            .ok()
            .is_some_and(|value| value.is_some());
        candidate
            && INITIAL_HTTP_RETRY_OBSERVER
                .try_with(|observer| observer.has_live_offer_receiver())
                .unwrap_or(false)
    }

    fn flush_deferred_terminal(&self) {
        let observation = self
            .deferred_terminal
            .lock()
            .ok()
            .and_then(|mut value| value.take());
        if let Some(observation) = observation {
            self.record(observation);
        }
    }

    pub(super) fn failure(
        &self,
        observation: AttemptObservation,
        stop: Option<RequestStopReason>,
        retry_after: Option<Duration>,
    ) -> RetryAttempt<Result<InitialResponse, LLMError>> {
        let mut observation = observation;
        let stop = stop.or_else(|| {
            if !self.is_continuous() && Instant::now() >= self.deadline {
                Some(RequestStopReason::TimeBudgetExhausted)
            } else if self.attempts_exhausted() {
                Some(RequestStopReason::AttemptsExhausted)
            } else {
                None
            }
        });
        observation.diagnostic.stop_reason = stop;
        // The shared driver resolves the actual stopping condition before this
        // placeholder can escape; scheduled retries never report exhaustion.
        RetryAttempt {
            result: Err(LLMError::RequestFailed(String::new())),
            retry: stop.is_none(),
            headers_timeout: None,
            status: observation
                .diagnostic
                .status
                .and_then(|s| StatusCode::from_u16(s).ok()),
            retry_after,
            deadline: (!self.is_continuous()).then_some(self.deadline),
            observation: Some(observation),
        }
    }
}
