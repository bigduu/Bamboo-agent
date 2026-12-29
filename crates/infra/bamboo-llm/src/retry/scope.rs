use super::{
    Arc, AtomicBool, Duration, Future, Instant, LLMError, LiveBootstrapOffer, Mutex, OnceLock,
    Ordering, StatusCode,
};
use std::sync::atomic::AtomicU32;

/// Secret-free evidence from the most recent retryable HTTP response while
/// establishing one provider stream. A fresh observer is scoped to each
/// bootstrap request so concurrent sessions cannot exchange diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InitialHttpRetry {
    pub status: u16,
    pub delay: Duration,
}

pub(super) type ConnectionRetryListener = dyn Fn(Option<Duration>) + Send + Sync;

#[derive(Default)]
pub struct InitialHttpRetryObserver {
    last: Mutex<Option<InitialHttpRetry>>,
    managed_requests: AtomicU32,
    retry_starts: AtomicU32,
    exhausted: AtomicBool,
    pub(super) stream_retry: OnceLock<Arc<StreamRetryPermit>>,
    pub(super) budget_managed: AtomicBool,
    active_request_policies: tokio::sync::watch::Sender<u32>,
    pub(super) terminal_diagnostic: Mutex<Option<bamboo_domain::LlmRequestDiagnostic>>,
    live_offer: Mutex<Option<tokio::sync::oneshot::Sender<LiveBootstrapOffer>>>,
    progress: OnceLock<Box<dyn Fn(InitialHttpRetry) + Send + Sync>>,
    pub(super) connection_retry: OnceLock<Box<ConnectionRetryListener>>,
    request_revision: OnceLock<(u64, tokio::sync::watch::Receiver<u64>)>,
    pub(super) superseded: tokio::sync::Notify,
}

impl std::fmt::Debug for InitialHttpRetryObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InitialHttpRetryObserver")
            .finish_non_exhaustive()
    }
}

impl InitialHttpRetryObserver {
    /// Retry attempts admitted for this model call and whether a transient
    /// failure reached a policy limit. A scheduled wait alone is not a start.
    pub fn retry_counts(&self) -> (u32, bool) {
        (
            self.retry_starts.load(Ordering::Relaxed),
            self.exhausted.load(Ordering::Relaxed),
        )
    }

    /// A single successful send can leave one attempt for an interrupted
    /// private stream. A corrected request, fallback or connector retry cannot.
    pub fn stream_retry_permit(&self) -> Option<Arc<StreamRetryPermit>> {
        self.check_stream_retry().ok()
    }

    /// Same authority check at response establishment and at interruption.
    /// The reason is bounded and contains no request or response data.
    pub fn check_stream_retry(&self) -> Result<Arc<StreamRetryPermit>, &'static str> {
        if self.managed_requests.load(Ordering::Acquire) != 1 {
            return Err("request_count");
        }
        if self.request_policy_active()
            || self.last().is_some()
            || self.terminal_diagnostic().is_some()
        {
            return Err("connector_policy");
        }
        let permit = self.stream_retry.get().ok_or("no_permit")?;
        if permit.spent.load(Ordering::Acquire) {
            return Err("permit_spent");
        }
        if permit.remaining().is_zero() {
            return Err("connector_deadline");
        }
        Ok(permit.clone())
    }

    /// Physical request claims and remaining connector time at the decision.
    pub fn stream_retry_budget(&self) -> (u32, Option<Duration>) {
        (
            self.managed_requests.load(Ordering::Acquire),
            self.stream_retry.get().map(|permit| permit.remaining()),
        )
    }

    /// Run a single primary bootstrap. A changed selection can interrupt its retry
    /// delay or suppress an unstarted send. An issued request can finish streaming.
    pub async fn at_request_revision<F: Future>(
        &self,
        expected: u64,
        revisions: tokio::sync::watch::Receiver<u64>,
        bootstrap: F,
    ) -> Option<F::Output> {
        if *revisions.borrow() > expected {
            return None;
        }
        self.request_revision
            .set((expected, revisions))
            .expect("fresh primary request observer");
        tokio::select! {
            biased;
            _ = self.superseded.notified() => None,
            result = bootstrap => Some(result),
        }
    }

    pub(super) async fn before_attempt(&self) {
        if self
            .request_revision
            .get()
            .is_some_and(|(expected, revisions)| *revisions.borrow() > *expected)
        {
            // at_request_revision owns this future and drops it before the transport begins.
            self.superseded.notify_one();
            std::future::pending::<()>().await;
        }
    }

    pub(super) async fn retry_delay(&self, delay: Duration) {
        if let Some((expected, revisions)) = self.request_revision.get() {
            let mut changes = revisions.clone();
            let superseded = tokio::select! {
                biased;
                Ok(_) = changes.wait_for(|value| value > expected) => true,
                _ = tokio::time::sleep(delay) => false,
            };
            if superseded {
                self.superseded.notify_one();
                std::future::pending::<()>().await;
            }
        } else {
            tokio::time::sleep(delay).await;
        }
    }

    /// Install a best-effort progress listener for this request bootstrap.
    pub fn report_progress(&self, listener: impl Fn(InitialHttpRetry) + Send + Sync + 'static) {
        let _ = self.progress.set(Box::new(listener));
    }

    /// Observe scheduled retries that had no HTTP response, then the end of
    /// that wait. No provider URL or error text is reported.
    pub fn report_connection_retry(
        &self,
        listener: impl Fn(Option<Duration>) + Send + Sync + 'static,
    ) {
        let _ = self.connection_retry.set(Box::new(listener));
    }

    /// The engine creates this once for an execution with a bound Host. Only
    /// the actual Anthropic request can fill its one-shot receiver.
    pub fn with_live_bootstrap() -> (
        Arc<Self>,
        tokio::sync::oneshot::Receiver<LiveBootstrapOffer>,
    ) {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let observer = Arc::new(Self::default());
        if let Ok(mut slot) = observer.live_offer.lock() {
            *slot = Some(sender);
        }
        (observer, receiver)
    }

    pub(super) fn has_live_offer_receiver(&self) -> bool {
        self.live_offer
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|sender| !sender.is_closed()))
            .unwrap_or(false)
    }

    pub(super) fn take_live_offer_sender(
        &self,
    ) -> Option<tokio::sync::oneshot::Sender<LiveBootstrapOffer>> {
        self.live_offer.lock().ok().and_then(|mut slot| slot.take())
    }

    /// Whether the provider owns a bounded request policy for this bootstrap.
    pub fn request_budget_managed(&self) -> bool {
        self.budget_managed.load(Ordering::Relaxed)
    }

    /// Only the actual send/retry scope may extend the outer bootstrap wait.
    /// Error parsing or other provider work after that scope stays bounded.
    pub fn request_policy_active(&self) -> bool {
        *self.active_request_policies.borrow() > 0
    }

    /// A gateway may reject a request in its first SSE frame. Wake the
    /// stream watchdog at both edges of the replacement request, even if
    /// the replacement sends headers and never sends any body bytes.
    pub fn subscribe_request_activity(&self) -> tokio::sync::watch::Receiver<u32> {
        self.active_request_policies.subscribe()
    }

    /// Evidence captured by this exact provider bootstrap, independent of the
    /// bounded process log buffer and concurrent sessions.
    pub fn terminal_diagnostic(&self) -> Option<bamboo_domain::LlmRequestDiagnostic> {
        self.terminal_diagnostic.lock().ok().and_then(|d| d.clone())
    }

    pub fn last(&self) -> Option<InitialHttpRetry> {
        *self
            .last
            .lock()
            .expect("initial HTTP retry observer poisoned")
    }

    pub(super) fn record(&self, status: StatusCode, delay: Duration) {
        let retry = InitialHttpRetry {
            status: status.as_u16(),
            delay,
        };
        *self
            .last
            .lock()
            .expect("initial HTTP retry observer poisoned") = Some(retry);
        if let Some(listener) = self.progress.get() {
            listener(retry);
        }
    }
}

tokio::task_local! {
    pub(super) static INITIAL_HTTP_RETRY_OBSERVER: Arc<InitialHttpRetryObserver>;
    static WORK_PHYSICAL_REQUEST: Arc<AtomicBool>;
    static STREAM_RETRY: Arc<StreamRetryPermit>;
}

/// Retains the original clock and a single shared physical send across all
/// provider routes. Only the engine can decide whether a stream stayed private.
pub struct StreamRetryPermit {
    pub(super) deadline: Instant,
    pub(super) spent: AtomicBool,
}

impl StreamRetryPermit {
    fn revoke(&self) {
        self.spent.store(true, Ordering::Release);
    }

    pub fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    pub async fn scope<T>(
        self: &Arc<Self>,
        request: impl Future<Output = Result<T, LLMError>>,
    ) -> Result<T, LLMError> {
        let expired = || {
            retry_exhausted();
            LLMError::RequestFailed("stream retry time budget exhausted".into())
        };
        if self.remaining().is_zero() {
            return Err(expired());
        }
        tokio::time::timeout_at(self.deadline, STREAM_RETRY.scope(self.clone(), request))
            .await
            .map_err(|_| expired())?
    }
}

pub(super) struct ManagedRequestScope(Option<Arc<InitialHttpRetryObserver>>);

impl ManagedRequestScope {
    pub(super) fn enter() -> Self {
        Self(
            INITIAL_HTTP_RETRY_OBSERVER
                .try_with(|observer| {
                    if let Some(permit) = observer.stream_retry.get() {
                        permit.revoke();
                    }
                    observer.budget_managed.store(true, Ordering::Relaxed);
                    observer
                        .active_request_policies
                        .send_modify(|count| *count += 1);
                    observer.clone()
                })
                .ok(),
        )
    }
}

impl Drop for ManagedRequestScope {
    fn drop(&mut self) {
        if let Some(observer) = &self.0 {
            observer
                .active_request_policies
                .send_modify(|count| *count -= 1);
        }
    }
}

/// One durable Work reservation permits one physical model request. The same
/// handle follows bootstrap and stream polls; fallbacks share its spent bit.
/// A retry must return through the Host for another durable reservation.
#[derive(Clone, Default)]
pub struct WorkPhysicalRequest(Arc<AtomicBool>);

impl WorkPhysicalRequest {
    pub async fn scope<F: Future>(&self, future: F) -> F::Output {
        WORK_PHYSICAL_REQUEST.scope(self.0.clone(), future).await
    }
}

pub(crate) fn work_request_budget_active() -> bool {
    WORK_PHYSICAL_REQUEST.try_with(|_| ()).is_ok()
}

pub(super) fn single_attempt_required() -> bool {
    work_request_budget_active() || non_replayable_recovery()
}

pub(crate) fn non_replayable_recovery() -> bool {
    STREAM_RETRY.try_with(|_| ()).is_ok()
        || crate::provider::current_completion_diagnostics()
            .is_some_and(|diagnostics| diagnostics.is_output_limit_recovery())
}

// Keep reporting separate from the permit and reservation counters. A
// compatibility fallback can claim a request without being a retry.
pub(super) fn retry_started() {
    let _ = INITIAL_HTTP_RETRY_OBSERVER.try_with(|observer| {
        observer.retry_starts.fetch_add(1, Ordering::Relaxed);
    });
}

pub(super) fn retry_exhausted() {
    let _ = INITIAL_HTTP_RETRY_OBSERVER.try_with(|observer| {
        observer.exhausted.store(true, Ordering::Relaxed);
    });
}

pub(super) fn claim_physical_request() -> Result<(), LLMError> {
    let _ = INITIAL_HTTP_RETRY_OBSERVER.try_with(|observer| {
        observer.managed_requests.fetch_add(1, Ordering::AcqRel);
    });
    if STREAM_RETRY
        .try_with(|permit| {
            permit.remaining().is_zero() || permit.spent.swap(true, Ordering::AcqRel)
        })
        .unwrap_or(false)
    {
        retry_exhausted();
        return Err(LLMError::RequestFailed(
            "stream retry send budget exhausted".into(),
        ));
    }
    WORK_PHYSICAL_REQUEST.try_with(|spent| {
        spent.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .map(|_| ())
            .map_err(|_| LLMError::RequestFailed("Work token reservation permits one physical model send; a new Host reservation is required".into()))
    }).unwrap_or(Ok(()))?;
    if STREAM_RETRY.try_with(|_| ()).is_ok() {
        // offer_stream_retry only permits an immediate replacement after
        // the first HTTP attempt returned successful headers.
        super::RetryStart {
            attempt: 2,
            delay: Duration::ZERO,
        }
        .record();
    }
    Ok(())
}

pub async fn observe_initial_http_retries<F: Future>(
    observer: Arc<InitialHttpRetryObserver>,
    future: F,
) -> F::Output {
    INITIAL_HTTP_RETRY_OBSERVER.scope(observer, future).await
}
