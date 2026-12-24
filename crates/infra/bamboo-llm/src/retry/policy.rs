//! Process-wide request limits and the per-execution continuous retry opt-in.

use std::future::Future;
use std::sync::Mutex;
use std::time::Duration;

/// Retry only establishment of the initial HTTP response. Successful streams
/// and tool execution are never replayed by this policy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum UpstreamRetry {
    #[default]
    Bounded,
    UntilCancelled,
}

tokio::task_local! {
    static UPSTREAM_RETRY: UpstreamRetry;
}

/// Scope this to one main-provider bootstrap. The owner must retain a
/// cancellation select around the future; dropping it cancels send/backoff.
/// Child tasks do not inherit the task-local opt-in.
pub async fn with_upstream_retry<F: Future>(policy: UpstreamRetry, future: F) -> F::Output {
    UPSTREAM_RETRY.scope(policy, future).await
}

pub(crate) fn continuous_request_retries() -> bool {
    !super::single_attempt_required()
        && UPSTREAM_RETRY
            .try_with(|p| *p == UpstreamRetry::UntilCancelled)
            .unwrap_or(false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InitialRequestLimits {
    pub total_budget: Duration,
    pub attempt_timeout: Duration,
}

impl Default for InitialRequestLimits {
    fn default() -> Self {
        // A headers deadline is a *discard* decision: the whole request body is
        // dropped and re-sent. Observed real latency makes a short one harmful
        // rather than protective — p95 first-byte latency is ~40s and the tail
        // runs into minutes when a shared gateway queues a request behind
        // others or prefill covers a few hundred thousand prompt tokens.
        // A deadline sitting at the median (20s) therefore discards requests
        // that were about to succeed, and repeating the attempt resends the
        // body instead of letting one in-flight request finish.
        Self {
            total_budget: Duration::from_secs(600),
            attempt_timeout: Duration::from_secs(180),
        }
    }
}

impl InitialRequestLimits {
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let defaults = Self::default();
        let duration = |name, fallback: Duration, maximum| {
            lookup(name)
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|v| (1..=maximum).contains(v))
                .map(Duration::from_millis)
                .unwrap_or(fallback)
        };
        Self {
            total_budget: duration(
                "BAMBOO_LLM_RETRY_TOTAL_BUDGET_MS",
                defaults.total_budget,
                3_600_000,
            ),
            attempt_timeout: duration(
                "BAMBOO_LLM_RETRY_ATTEMPT_TIMEOUT_MS",
                defaults.attempt_timeout,
                600_000,
            ),
        }
    }
}

/// Operator settings are read once, like the existing retry count/backoff env.
/// Invalid or overflowing values retain finite defaults. No live config writes.
pub fn initial_request_limits() -> InitialRequestLimits {
    live_policy()
        .map(|policy| policy.limits)
        .unwrap_or_else(|| InitialRequestLimits::from_lookup(|key| std::env::var(key).ok()))
}

/// Both halves of the policy, read under one lock.
///
/// A request must not combine the attempt count from one policy with the
/// deadlines of another: a configuration change landing between two separate
/// reads would produce a combination the operator never configured. Callers
/// that build a request should take this snapshot once and thread it through.
pub fn policy_snapshot() -> (InitialRequestLimits, RetryConfig) {
    match live_policy() {
        Some(policy) => (policy.limits, policy.retry),
        None => (
            InitialRequestLimits::from_lookup(|key| std::env::var(key).ok()),
            RetryConfig::from_env(),
        ),
    }
}

#[derive(Debug, serde::Serialize)]
pub struct UpstreamRetryDefaults {
    pub supported_modes: [&'static str; 2],
    pub default_mode: &'static str,
    pub max_attempts: u32,
    pub total_budget_ms: u64,
    pub attempt_timeout_ms: u64,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
}

pub fn upstream_retry_defaults() -> UpstreamRetryDefaults {
    let (limits, retry) = policy_snapshot();
    UpstreamRetryDefaults {
        supported_modes: ["bounded", "until_cancelled"],
        default_mode: "bounded",
        max_attempts: retry.max_attempts,
        total_budget_ms: limits.total_budget.as_millis() as u64,
        attempt_timeout_ms: limits.attempt_timeout.as_millis() as u64,
        base_delay_ms: retry.base_delay.as_millis() as u64,
        max_delay_ms: retry.max_delay.as_millis() as u64,
    }
}

/// Default number of retries after the first attempt. Six total attempts keep
/// the interactive default finite while tolerating a longer gateway outage.
pub(super) const DEFAULT_MAX_RETRIES: u32 = 5;
/// Default maximum number of *attempts* (1 initial + [`DEFAULT_MAX_RETRIES`]).
pub(super) const DEFAULT_MAX_ATTEMPTS: u32 = DEFAULT_MAX_RETRIES + 1;
/// Default base delay for the first backoff step.
const DEFAULT_BASE_DELAY_MS: u64 = 500;
/// Default cap on any single *computed* backoff sleep.
const DEFAULT_MAX_DELAY_MS: u64 = 30_000;

/// Tunables for the transient-failure retry loop.
///
/// Values are read from environment variables via [`RetryConfig::from_env`]
/// with the documented defaults:
/// - `BAMBOO_LLM_MAX_RETRIES` — number of *retries* after the first attempt, so
///   total attempts = retries + 1 (default `5` retries → up to 6 attempts; `0`
///   disables retrying).
/// - `BAMBOO_LLM_RETRY_BASE_DELAY_MS` — base backoff delay in ms (default 500).
/// - `BAMBOO_LLM_RETRY_MAX_DELAY_MS` — per-sleep cap in ms (default 30000).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryConfig {
    /// Total number of attempts, including the first. `1` disables retrying.
    pub max_attempts: u32,
    /// Base delay used for exponential backoff (`base * 2^attempt`).
    pub base_delay: Duration,
    /// Upper bound applied to every individual backoff sleep.
    pub max_delay: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            base_delay: Duration::from_millis(DEFAULT_BASE_DELAY_MS),
            max_delay: Duration::from_millis(DEFAULT_MAX_DELAY_MS),
        }
    }
}

impl RetryConfig {
    /// Build a [`RetryConfig`] from environment variables, falling back to the
    /// documented defaults for any unset / unparseable value.
    ///
    /// `BAMBOO_LLM_MAX_RETRIES` is interpreted as the number of *retries* on top
    /// of the initial attempt, matching the issue wording ("max 3 retries").
    /// A value of `0` disables retrying entirely (a single attempt).
    pub fn from_env() -> Self {
        let default = Self::default();

        let max_attempts = std::env::var("BAMBOO_LLM_MAX_RETRIES")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            // retries -> attempts (initial + retries), saturating to avoid overflow.
            .map(|retries| retries.saturating_add(1))
            .unwrap_or(default.max_attempts);

        let base_delay = std::env::var("BAMBOO_LLM_RETRY_BASE_DELAY_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or(default.base_delay);

        let max_delay = std::env::var("BAMBOO_LLM_RETRY_MAX_DELAY_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or(default.max_delay);

        Self {
            max_attempts: max_attempts.max(1),
            base_delay,
            max_delay,
        }
    }
}

/// One immutable snapshot of the operator-tunable initial-request policy.
///
/// Both halves travel together: a retry loop is only meaningful together with
/// the deadline and budget it may spend, so they are replaced atomically rather
/// than as two independent globals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LiveRequestPolicy {
    limits: InitialRequestLimits,
    retry: RetryConfig,
}

/// Process-wide retry config.
///
/// Providers don't carry a `RetryConfig` field (keeps their structs and the
/// many constructors untouched); they call [`global`] at the send site instead.
/// The environment is the initial source, and the owner of the live
/// configuration may replace it later with [`configure`] so a settings-page
/// change takes effect without a process restart.
pub fn global() -> RetryConfig {
    live_policy()
        .map(|policy| policy.retry)
        .unwrap_or_else(RetryConfig::from_env)
}

/// Replace the process-wide initial-request policy from a validated
/// configuration value. Called by the configuration owner on startup and on
/// every applied change; providers read it at the next send.
pub fn configure(policy: InitialRequestLimits, retry: RetryConfig) {
    *policy_slot() = Some(LiveRequestPolicy {
        limits: policy,
        retry,
    });
}

/// Drop the published override so the environment-derived policy applies again.
///
/// Needed when the operator *removes* a previously saved policy: leaving the old
/// override installed would keep requests on settings the configuration no
/// longer contains. Calling this when nothing was ever published is a no-op, so
/// a deployment that only tunes `BAMBOO_LLM_RETRY_*` is unaffected.
pub fn clear_published_policy() {
    *policy_slot() = None;
}

fn policy_slot() -> std::sync::MutexGuard<'static, Option<LiveRequestPolicy>> {
    static POLICY: Mutex<Option<LiveRequestPolicy>> = Mutex::new(None);
    POLICY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn live_policy() -> Option<LiveRequestPolicy> {
    *policy_slot()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_are_configurable_and_invalid_values_keep_finite_defaults() {
        let configured = InitialRequestLimits::from_lookup(|key| {
            Some(
                match key {
                    "BAMBOO_LLM_RETRY_TOTAL_BUDGET_MS" => "300000",
                    _ => "45000",
                }
                .into(),
            )
        });
        assert_eq!(configured.total_budget, Duration::from_secs(300));
        assert_eq!(configured.attempt_timeout, Duration::from_secs(45));
        for value in ["0", "-1", "bad", "18446744073709551615"] {
            assert_eq!(
                InitialRequestLimits::from_lookup(|_| Some(value.into())),
                InitialRequestLimits::default()
            );
        }
    }

    /// The default headers deadline must stay well clear of ordinary
    /// first-byte latency, and the operator ceiling must not be tighter than
    /// the deadline it is supposed to bound.
    #[test]
    fn defaults_tolerate_slow_first_byte_and_the_ceiling_admits_them() {
        let defaults = InitialRequestLimits::default();
        assert_eq!(defaults.attempt_timeout, Duration::from_secs(180));
        assert_eq!(defaults.total_budget, Duration::from_secs(600));
        assert!(defaults.attempt_timeout < defaults.total_budget);

        let ceiling = InitialRequestLimits::from_lookup(|key| {
            Some(
                match key {
                    "BAMBOO_LLM_RETRY_TOTAL_BUDGET_MS" => "3600000",
                    _ => "600000",
                }
                .into(),
            )
        });
        assert_eq!(ceiling.attempt_timeout, Duration::from_secs(600));
        assert_eq!(ceiling.total_budget, Duration::from_secs(3_600));

        // One millisecond past the ceiling is not silently clamped; it falls
        // back to the finite default instead of widening the policy.
        assert_eq!(
            InitialRequestLimits::from_lookup(|key| Some(
                match key {
                    "BAMBOO_LLM_RETRY_TOTAL_BUDGET_MS" => "3600000",
                    _ => "600001",
                }
                .into(),
            )),
            InitialRequestLimits {
                total_budget: Duration::from_secs(3_600),
                attempt_timeout: defaults.attempt_timeout,
            }
        );
    }

    #[test]
    fn wire_requires_an_explicit_known_mode() {
        assert_eq!(
            serde_json::from_str::<UpstreamRetry>(r#"{"mode":"until_cancelled"}"#).unwrap(),
            UpstreamRetry::UntilCancelled
        );
        assert!(serde_json::from_str::<UpstreamRetry>(r#"{"mode":"forever"}"#).is_err());
        assert!(serde_json::from_str::<UpstreamRetry>(r#"{}"#).is_err());
        assert_eq!(UpstreamRetry::default(), UpstreamRetry::Bounded);
    }

    #[tokio::test]
    async fn opt_in_is_scoped_and_cannot_override_work_physical_reservations() {
        assert!(!continuous_request_retries());
        with_upstream_retry(UpstreamRetry::UntilCancelled, async {
            assert!(continuous_request_retries());
            assert!(!tokio::spawn(async { continuous_request_retries() })
                .await
                .unwrap());
            super::super::WorkPhysicalRequest::default()
                .scope(async {
                    assert!(!continuous_request_retries());
                })
                .await;
        })
        .await;
        assert!(!continuous_request_retries());
    }
}
