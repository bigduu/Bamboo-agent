use crate::runtime::agent::{ChatModelLimits, OutputLimitSource};
use crate::runtime::config::AgentLoopConfig;
use bamboo_agent_core::{Message, Session};
use bamboo_compression::limits::{
    load_model_limits_from_unified_config, ModelLimit, DEFAULT_MAX_CONTEXT_TOKENS,
};
use bamboo_compression::{ModelLimitsRegistry, TiktokenTokenCounter, TokenBudget, TokenCounter};
use bamboo_domain::bounded_dedup::{BoundedFingerprintSet, DEFAULT_BOUNDED_FINGERPRINT_CAPACITY};
use bamboo_llm::provider::{LLMProvider, ProviderModelInfo};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

const MODEL_INFO_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, PartialEq, Eq)]
enum WindowMode {
    AgentRound,
    Child,
    Summary,
}

struct ResolvedModelBudget {
    budget: TokenBudget,
    uses_context_fallback: bool,
    configured_output: Option<u32>,
    reported_output: Option<u32>,
}

impl ResolvedModelBudget {
    fn chat_limits(&self) -> ChatModelLimits {
        let output = self.budget.output_token_limit();
        let source = match output {
            None => OutputLimitSource::Unknown,
            Some(_) if self.configured_output == self.reported_output => OutputLimitSource::Both,
            Some(_) if self.configured_output == output => OutputLimitSource::Configured,
            Some(_) => OutputLimitSource::Reported,
        };
        ChatModelLimits {
            max_context_tokens: self.budget.max_context_tokens,
            uses_context_fallback: self.uses_context_fallback,
            context_window_is_estimate: self.budget.context_window_is_estimate,
            max_input_tokens: self.budget.max_input_tokens,
            configured_max_output_tokens: self.configured_output,
            reported_max_output_tokens: self.reported_output,
            max_output_tokens: output,
            output_limit_source: source,
        }
    }
}

static STATIC_WARNINGS: LazyLock<BoundedFingerprintSet> =
    LazyLock::new(|| BoundedFingerprintSet::new(DEFAULT_BOUNDED_FINGERPRINT_CAPACITY));

fn model_limits_path(config: &AgentLoopConfig) -> PathBuf {
    let data_dir = config
        .app_data_dir
        .clone()
        .unwrap_or_else(bamboo_config::paths::bamboo_dir);
    bamboo_compression::limits::get_default_config_path(&data_dir)
}

/// Durable accounting reserves actual configured/reported ceilings. A prompt
/// estimator or the chat/summarizer's compatibility fallback is not evidence of
/// a provider's maximum input size.
pub(crate) async fn resolve_known_token_ceilings(
    config: &AgentLoopConfig,
    model: &str,
    provider: &dyn LLMProvider,
) -> Option<(u32, u32)> {
    let configured = resolve_configured_model_limit(
        config,
        model,
        &model_limits_path(config),
        "work_accounting",
    )
    .await;
    let reported = if configured
        .as_ref()
        .is_none_or(|limit| limit.max_output_tokens.is_none())
    {
        provider
            .model_info_for_request(model)
            .await
            .ok()?
            .filter(|info| info.id == model)
    } else {
        None
    };
    let input = configured
        .as_ref()
        .map(|limit| limit.max_context_tokens)
        .or_else(|| {
            let reported = reported.as_ref()?;
            reported.max_input_tokens.or(reported.max_context_tokens)
        })?;
    let output = configured
        .and_then(|limit| limit.max_output_tokens)
        .or_else(|| reported?.max_output_tokens)?;
    (input > 0 && output > 0).then_some((input, output))
}

/// Resolve an auxiliary model's budget for its selected route.
pub(crate) async fn resolve_auxiliary_token_budget(
    config: &AgentLoopConfig,
    model_name: &str,
    llm: &dyn LLMProvider,
) -> TokenBudget {
    let configured = auxiliary_configured_model_limit(config, model_name).await;
    resolve_auxiliary_provider_budget(configured.as_ref(), model_name, llm).await
}

pub(super) async fn auxiliary_configured_model_limit(
    config: &AgentLoopConfig,
    model_name: &str,
) -> Option<ModelLimit> {
    resolve_configured_model_limit(config, model_name, &model_limits_path(config), "auxiliary")
        .await
}

pub(super) async fn resolve_auxiliary_provider_budget(
    configured: Option<&ModelLimit>,
    model_name: &str,
    llm: &dyn LLMProvider,
) -> TokenBudget {
    let reported = reported_model_limits(llm, model_name).await;
    resolve_window(configured, reported.as_ref(), WindowMode::Summary).budget
}

/// Return the wire ceiling and verified joint-window allowance for this input.
pub fn auxiliary_output_limits(
    budget: &TokenBudget,
    messages: &[Message],
) -> Option<(Option<u32>, Option<u32>)> {
    let has_joint_window = budget.joint_context_limit().is_some();
    let input = if has_joint_window || budget.max_input_tokens.is_some() {
        TiktokenTokenCounter::default().count_messages(messages)
    } else {
        0
    };
    auxiliary_output_limits_for_input(budget, input)
}

pub(crate) fn auxiliary_output_limits_for_input(
    budget: &TokenBudget,
    input_tokens: u32,
) -> Option<(Option<u32>, Option<u32>)> {
    let available = budget.output_limit_for_input(input_tokens);
    (available > 0).then_some((
        budget.output_token_limit().map(|_| available),
        budget.joint_context_limit().map(|_| available),
    ))
}

/// The selected budget already incorporates model or session settings.
/// The run limit applies here only when neither a budget nor a retry supplies a cap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OutputSource {
    Budget,
    Retry,
    RunFallback,
    ProviderDefault,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct RoundOutputPlan {
    pub source: OutputSource,
    pub requested: Option<u32>,
    // A known window can constrain the adapter even when no cap is requested.
    pub window_limit: Option<u32>,
    pub input_limit: u32,
}

impl RoundOutputPlan {
    pub fn resolve(
        budget: &TokenBudget,
        input_tokens: u32,
        retry_limit: Option<u64>,
        run_fallback: Option<u64>,
    ) -> Self {
        let (source, requested) = match (budget.output_token_limit(), retry_limit, run_fallback) {
            (Some(cap), Some(retry), _) if retry < u64::from(cap) => {
                (OutputSource::Retry, Some(retry))
            }
            (Some(cap), _, _) => (OutputSource::Budget, Some(u64::from(cap))),
            (None, Some(retry), _) => (OutputSource::Retry, Some(retry)),
            (None, None, Some(limit)) => (OutputSource::RunFallback, Some(limit)),
            (None, None, None) => (OutputSource::ProviderDefault, None),
        };
        let requested = requested.map(|n| u32::try_from(n).unwrap_or(u32::MAX));
        let window_limit = budget.output_reserve_tokens.and_then(|_| {
            let available = budget.output_limit_for_input(input_tokens);
            match requested {
                Some(limit) => Some(limit.min(available)),
                None => (available != u32::MAX).then_some(available),
            }
        });
        let input_limit = match budget.joint_context_limit() {
            Some(context) => {
                let reserved = if budget.output_reserve_tokens.is_some() {
                    requested
                        .unwrap_or(u32::MAX)
                        .min(budget.output_reserve())
                        .saturating_add(budget.safety_margin)
                } else {
                    requested.unwrap_or_default()
                };
                context.saturating_sub(reserved).min(budget.input_ceiling())
            }
            None => budget.max_request_input_tokens(),
        };
        Self {
            source,
            requested,
            window_limit,
            input_limit,
        }
    }

    pub fn output_limit(&self) -> Option<u32> {
        self.requested
            .map(|limit| self.window_limit.unwrap_or(limit))
    }

    /// Charge the larger prompt when refitting a retry. A provider-selected
    /// output has no finite upper bound for this check.
    pub(super) fn retry_exceeds_run_budget(
        &self,
        policy: Option<super::RoundRecoveryPolicy<'_>>,
        resuming: bool,
        input_tokens: u32,
    ) -> bool {
        let Some(policy) = policy.filter(|p| resuming || p.retry.is_some()) else {
            return false;
        };
        let Some(remaining) = policy.remaining_run_tokens else {
            return false;
        };
        u64::from(input_tokens)
            .max(policy.previous_prompt_tokens)
            .saturating_add(self.output_limit().map_or(u64::MAX, u64::from))
            > remaining
    }
}

/// Resolve the same model window as an ordinary chat round, before any
/// session-specific budget override.
pub(crate) async fn resolve_chat_model_limits(
    config: &AgentLoopConfig,
    model: &str,
    provider: &dyn LLMProvider,
) -> ChatModelLimits {
    resolve_model_token_budget(
        config,
        &model_limits_path(config),
        model,
        provider,
        WindowMode::AgentRound,
    )
    .await
    .chat_limits()
}

pub(super) async fn resolve_token_budget(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    llm: &dyn LLMProvider,
) -> TokenBudget {
    let model_limits_path = model_limits_path(config);
    resolve_token_budget_with_model_limits_path(
        session,
        config,
        model_name,
        llm,
        &model_limits_path,
        true,
    )
    .await
}

pub(super) async fn resolve_child_token_budget(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    llm: &dyn LLMProvider,
) -> TokenBudget {
    resolve_token_budget_with_model_limits_path(
        session,
        config,
        model_name,
        llm,
        &model_limits_path(config),
        false,
    )
    .await
}

async fn resolve_token_budget_with_model_limits_path(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    llm: &dyn LLMProvider,
    model_limits_path: &Path,
    dynamic: bool,
) -> TokenBudget {
    // Priority: session/child override > config override > freshly-resolved
    // model defaults.
    if let Some(ref budget) = session.token_budget {
        tracing::debug!("Using session-specific token budget");
        let resolved = config
            .context_management
            .apply_compression_policy(budget.clone());
        session.resolved_token_budget = Some((model_name.to_string(), resolved.clone()));
        return resolved;
    }

    if let Some(ref budget) = config.token_budget {
        tracing::debug!("Using config token budget");
        let resolved = config
            .context_management
            .apply_compression_policy(budget.clone());
        session.resolved_token_budget = Some((model_name.to_string(), resolved.clone()));
        return resolved;
    }

    let mode = if dynamic {
        WindowMode::AgentRound
    } else {
        WindowMode::Child
    };
    let model_budget =
        resolve_model_token_budget(config, model_limits_path, model_name, llm, mode).await;
    if model_budget.uses_context_fallback {
        tracing::debug!(
            model = model_name,
            context = model_budget.budget.max_context_tokens,
            "Estimating a planning window because the route supplied no context or input limit"
        );
    }
    let resolved = config
        .context_management
        .apply_compression_policy(model_budget.budget);

    // Publish the freshly resolved budget on the session so every downstream
    // reader in this round — `build_context_pressure` (tool-output truncation),
    // the server context bar, `estimate_context_compression_exposure` — sees the
    // same limits via `Session::effective_token_budget` instead of `None`
    // (issue #20 bug 1). This runtime snapshot is never used to skip resolution:
    // every new round reads the host's latest validated section (or the
    // standalone model_limits.json) and refreshes provider metadata, so an edit
    // takes effect in an already-running session.
    session.resolved_token_budget = Some((model_name.to_string(), resolved.clone()));

    resolved
}

async fn resolve_model_token_budget(
    config: &AgentLoopConfig,
    model_limits_path: &Path,
    model_name: &str,
    llm: &dyn LLMProvider,
    mode: WindowMode,
) -> ResolvedModelBudget {
    // An omitted configured field can be filled by the selected route without
    // replacing configured fields on the same row.
    let configured_limit =
        resolve_configured_model_limit(config, model_name, model_limits_path, "chat").await;
    let provider_limit = resolve_provider_runtime_limit(config, llm, model_name).await;
    resolve_window(configured_limit.as_ref(), provider_limit.as_ref(), mode)
}

/// Resolve user-configured limits without mixing source precedence into a
/// single registry.
///
/// The dedicated revisioned sidecar is the authoritative first layer. A
/// legacy flattened config entry is still checked per model when the sidecar
/// has no matching pattern, which supports gradual migration without allowing
/// an exact provider metadata record to shadow a user family pattern.
async fn resolve_configured_model_limit(
    config: &AgentLoopConfig,
    model_name: &str,
    model_limits_path: &Path,
    purpose: &str,
) -> Option<ModelLimit> {
    let mut dedicated_registry = ModelLimitsRegistry::with_config_path(model_limits_path);
    let loaded = if let Some(section) = &config.model_limits_section {
        let snapshot = section.snapshot();
        apply_model_limits_section(&mut dedicated_registry, &snapshot.data)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    } else {
        dedicated_registry.load_user_config().await
    };
    if let Err(error) = loaded {
        if error.kind() == std::io::ErrorKind::InvalidData {
            let error_fingerprint = error.to_string();
            let key = ("invalid-model-limits-file", model_limits_path);
            if STATIC_WARNINGS.insert_if_new(&key, &error_fingerprint) {
                tracing::warn!(
                    model = model_name,
                    purpose,
                    error = %error,
                    path = ?model_limits_path,
                    "Failed to resolve configured model limits; checking legacy configured limits"
                );
            } else {
                tracing::debug!(
                    model = model_name,
                    purpose,
                    error = %error,
                    path = ?model_limits_path,
                    "Failed to resolve configured model limits; checking legacy configured limits"
                );
            }
        } else {
            tracing::warn!(
                model = model_name,
                purpose,
                error = %error,
                path = ?model_limits_path,
                "Failed to resolve configured model limits; checking legacy configured limits"
            );
        }
    } else if let Some(limit) = dedicated_registry.get(model_name) {
        return Some(limit);
    }

    // The legacy value is snapshotted from the live in-memory config at
    // loop-config build time. Do not re-read Config::new() here: that would
    // diverge from the server's live config and clobber the global env cache
    // (#38).
    legacy_model_limit(config.legacy_model_limits.as_ref(), model_name)
}

pub(crate) fn configured_model_ceilings(
    section: Option<&bamboo_config::ModelLimitsSection>,
    legacy: Option<&serde_json::Value>,
    model: &str,
) -> Option<(u32, u32)> {
    let mut registry = ModelLimitsRegistry::new();
    if let Some(section) = section {
        apply_model_limits_section(&mut registry, section).ok()?;
    }
    let limit = registry
        .get(model)
        .or_else(|| legacy_model_limit(legacy, model))?;
    let output = limit.max_output_tokens?;
    (limit.max_context_tokens > 0 && output > 0).then_some((limit.max_context_tokens, output))
}

fn apply_model_limits_section(
    registry: &mut ModelLimitsRegistry,
    section: &bamboo_config::ModelLimitsSection,
) -> serde_json::Result<()> {
    for limit in
        serde_json::from_value::<Vec<ModelLimit>>(serde_json::Value::Array(section.0.clone()))?
    {
        registry.add_limit(limit);
    }
    Ok(())
}

fn legacy_model_limit(legacy: Option<&serde_json::Value>, model: &str) -> Option<ModelLimit> {
    let mut registry = ModelLimitsRegistry::new();
    apply_legacy_model_limits(&mut registry, legacy);
    registry.get(model)
}

/// Apply the legacy `config.json` `model_limits` value (snapshotted from the
/// live in-memory config) to `registry`. Pure: parses the JSON and adds each
/// limit; a parse error is logged and ignored (the registry keeps its defaults).
fn apply_legacy_model_limits(
    registry: &mut ModelLimitsRegistry,
    legacy_model_limits: Option<&serde_json::Value>,
) {
    match load_model_limits_from_unified_config(legacy_model_limits) {
        Ok(Some(limits)) => {
            for limit in limits {
                registry.add_limit(limit);
            }
        }
        Ok(None) => {}
        Err(error) => {
            let error_fingerprint = error.to_string();
            if STATIC_WARNINGS.insert_if_new("legacy-model-limits", &error_fingerprint) {
                tracing::warn!(
                    "Failed to parse legacy model limits from config.json key 'model_limits': {}.",
                    error
                );
            } else {
                tracing::debug!(
                    "Failed to parse legacy model limits from config.json key 'model_limits': {}.",
                    error
                );
            }
        }
    }
}

async fn resolve_provider_runtime_limit(
    config: &AgentLoopConfig,
    llm: &dyn LLMProvider,
    model_name: &str,
) -> Option<ProviderModelInfo> {
    // Host-supplied providers without a configured route can still use local
    // limits. Ordinary configured UI, CLI and SDK runs carry a provider name.
    if config.provider_name.is_none() && config.provider_type.is_none() {
        return None;
    }
    reported_model_limits(llm, model_name).await
}

async fn reported_model_limits(
    llm: &dyn LLMProvider,
    model_name: &str,
) -> Option<ProviderModelInfo> {
    match tokio::time::timeout(MODEL_INFO_TIMEOUT, llm.model_info_for_request(model_name)).await {
        Ok(Ok(entry)) => entry.filter(|entry| {
            entry.id == model_name
                && (entry.max_context_tokens.is_some()
                    || entry.max_input_tokens.is_some()
                    || entry.max_output_tokens.is_some())
        }),
        _ => {
            tracing::debug!(model = model_name, "Provider model limits unavailable");
            None
        }
    }
}

fn resolve_window(
    configured: Option<&ModelLimit>,
    reported: Option<&ProviderModelInfo>,
    mode: WindowMode,
) -> ResolvedModelBudget {
    fn tighter(left: Option<u32>, right: Option<u32>) -> Option<u32> {
        match (left, right) {
            (Some(left), Some(right)) => Some(left.min(right)),
            _ => left.or(right),
        }
    }

    let joint_window = tighter(
        configured.map(|limit| limit.max_context_tokens),
        reported.and_then(|info| info.max_context_tokens),
    );
    let input_limit = reported.and_then(|info| info.max_input_tokens);
    let configured_output = configured.and_then(|limit| limit.max_output_tokens);
    let reported_output = reported.and_then(|info| info.max_output_tokens);
    let output_limit = tighter(configured_output, reported_output);
    // Separate input/output limits give a planning bound. They do not
    // establish a provider's joint context window.
    let context = joint_window
        .or_else(|| input_limit.map(|input| input.saturating_add(output_limit.unwrap_or(0))))
        .unwrap_or(DEFAULT_MAX_CONTEXT_TOKENS);
    let compression_window = context.min(input_limit.unwrap_or(u32::MAX));
    let safety_margin = configured
        .and_then(|limit| limit.safety_margin)
        .unwrap_or_else(|| ModelLimit::new("", compression_window).get_safety_margin());
    let mut budget = TokenBudget::with_safety_margin(
        context,
        output_limit.unwrap_or(u32::MAX),
        bamboo_compression::BudgetStrategy::default(),
        safety_margin,
    );
    budget.context_window_is_estimate = joint_window.is_none();
    budget.max_input_tokens = input_limit;
    if mode == WindowMode::AgentRound || output_limit.is_none() {
        budget.output_reserve_tokens = Some(budget.max_output_tokens.min(safety_margin.max(1)));
    }
    tracing::debug!(
        configured = configured.is_some(),
        provider_metadata = reported.is_some(),
        ?joint_window,
        ?input_limit,
        ?output_limit,
        planning_window = context,
        "Resolved model token limits"
    );
    ResolvedModelBudget {
        budget,
        uses_context_fallback: joint_window.is_none() && input_limit.is_none(),
        configured_output,
        reported_output,
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use futures::{stream, Stream};
    use tracing::{Event, Level, Subscriber};
    use tracing_subscriber::layer::{Context, Layer};
    use tracing_subscriber::prelude::*;

    use super::*;
    use bamboo_agent_core::{tools::ToolSchema, Message};
    use bamboo_llm::provider::{LLMError, ProviderModelInfo, Result};
    use bamboo_llm::types::LLMChunk;

    #[derive(Clone)]
    struct TokenBudgetLevelCollector(Arc<Mutex<Vec<Level>>>);

    impl<S> Layer<S> for TokenBudgetLevelCollector
    where
        S: Subscriber,
    {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            if event
                .metadata()
                .target()
                .ends_with("round_lifecycle::token_budget")
            {
                self.0
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(*event.metadata().level());
            }
        }
    }

    #[test]
    fn round_output_prefers_the_tighter_retry_and_only_falls_back_to_the_run_limit() {
        let mut budget = TokenBudget::new(20_000, 4_000, Default::default());
        for (retry, source, limit) in [
            (None, OutputSource::Budget, 4_000),
            (Some(5_000), OutputSource::Budget, 4_000),
            (Some(4_000), OutputSource::Budget, 4_000),
            (Some(1_500), OutputSource::Retry, 1_500),
            (Some(0), OutputSource::Retry, 0),
        ] {
            let plan = RoundOutputPlan::resolve(&budget, 700, retry, Some(100));
            assert_eq!(plan.source, source);
            assert_eq!(plan.output_limit(), Some(limit));
            assert_eq!(plan.window_limit, None);
            assert_eq!(plan.input_limit, 20_000 - limit);
        }

        budget.max_output_tokens = u32::MAX;
        let retry = RoundOutputPlan::resolve(&budget, 700, Some(1_200), Some(100));
        assert_eq!(retry.source, OutputSource::Retry);
        assert_eq!(retry.output_limit(), Some(1_200));
        let fallback = RoundOutputPlan::resolve(&budget, 700, None, Some(u64::MAX));
        assert_eq!(fallback.source, OutputSource::RunFallback);
        assert_eq!(fallback.output_limit(), Some(u32::MAX));
        assert_eq!(fallback.input_limit, 0);
    }

    #[test]
    fn retry_charges_the_larger_prompt_and_only_the_effective_output_limit() {
        let mut budget = TokenBudget::new(20_000, u32::MAX, Default::default());
        budget.output_reserve_tokens = Some(1_000);
        let capped = RoundOutputPlan::resolve(&budget, 7_000, Some(18_000), None);
        let cap = u64::from(capped.output_limit().unwrap());
        assert!(cap < 18_000);
        let policy = |remaining| {
            Some(super::super::RoundRecoveryPolicy {
                remaining_run_tokens: Some(remaining),
                previous_prompt_tokens: 7_500,
                ..Default::default()
            })
        };
        assert!(!capped.retry_exceeds_run_budget(policy(1), false, 7_000));
        assert!(!capped.retry_exceeds_run_budget(None, true, 7_000));
        assert!(!capped.retry_exceeds_run_budget(policy(7_500 + cap), true, 7_000));
        assert!(capped.retry_exceeds_run_budget(policy(7_500 + cap - 1), true, 7_000));
        assert!(capped.retry_exceeds_run_budget(policy(7_500 + cap), true, 7_501));
        let omitted = RoundOutputPlan::resolve(&budget, 7_000, None, None);
        assert!(omitted.retry_exceeds_run_budget(policy(u64::MAX - 1), true, 7_000));
        assert!(!omitted.retry_exceeds_run_budget(policy(u64::MAX), true, 7_000));
    }

    #[test]
    fn round_output_distinguishes_default_omission_from_exhausted_window() {
        let mut budget = TokenBudget::new(20_000, u32::MAX, Default::default());
        budget.output_reserve_tokens = Some(1_000);
        let default = RoundOutputPlan::resolve(&budget, 7_000, None, None);
        assert_eq!(default.source, OutputSource::ProviderDefault);
        assert_eq!(default.output_limit(), None);
        assert_eq!(default.input_limit, 19_000 - budget.safety_margin);
        let small_retry = RoundOutputPlan::resolve(&budget, 700, Some(400), None);
        assert_eq!(small_retry.input_limit, 19_600 - budget.safety_margin);
        assert_eq!(small_retry.output_limit(), Some(400));
        let available = budget.output_limit_for_input(7_000);
        assert_eq!(default.window_limit, Some(available));
        let limited = RoundOutputPlan::resolve(&budget, 7_000, Some(18_000), None);
        assert_eq!(limited.requested, Some(18_000));
        assert_eq!(limited.output_limit(), Some(available));
        assert_eq!(limited.input_limit, default.input_limit);

        let full = RoundOutputPlan::resolve(&budget, 20_000, None, None);
        assert_eq!(full.output_limit(), None);
        assert_eq!(full.window_limit, Some(0));
        budget.context_window_is_estimate = true;
        let estimated = RoundOutputPlan::resolve(&budget, 7_000, None, None);
        assert_eq!(estimated.output_limit(), None);
        assert_eq!(estimated.window_limit, None);
        assert_eq!(estimated.input_limit, budget.max_request_input_tokens());
    }

    #[test]
    fn apply_legacy_model_limits_adds_parsed_limits_to_registry() {
        // A legacy config.json `model_limits` value, as snapshotted into
        // AgentLoopConfig.legacy_model_limits from the live in-memory config.
        let legacy = serde_json::json!([
            { "model_pattern": "legacy-model", "max_context_tokens": 12345 }
        ]);
        let mut registry = ModelLimitsRegistry::new();
        apply_legacy_model_limits(&mut registry, Some(&legacy));
        let got = registry
            .get("legacy-model")
            .expect("legacy model limit was applied to the registry");
        assert_eq!(got.max_context_tokens, 12345);
    }

    #[test]
    fn apply_legacy_model_limits_is_noop_for_none_or_malformed() {
        let mut registry = ModelLimitsRegistry::new();
        // No legacy value -> nothing added.
        apply_legacy_model_limits(&mut registry, None);
        assert!(registry.get("legacy-model").is_none());
        // Malformed value -> logged + ignored, not a panic, nothing added.
        let bad = serde_json::json!({ "not": "an array" });
        apply_legacy_model_limits(&mut registry, Some(&bad));
        assert!(registry.get("legacy-model").is_none());
    }

    fn write_snapshot_limit(path: &Path, revision: u64, model: &str, context: u32) {
        std::fs::write(
            path,
            serde_json::to_vec(&serde_json::json!({
                "schema_version": 1,
                "revision": revision,
                "data": [{
                    "model_pattern": model,
                    "max_context_tokens": context,
                    "max_output_tokens": 4_000,
                    "safety_margin": 400
                }]
            }))
            .unwrap(),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn hosted_model_limits_follow_live_lkg_across_rounds_and_repair() {
        let dir = tempfile::tempdir().unwrap();
        let facade = bamboo_config::ConfigFacade::open_or_migrate(dir.path()).unwrap();
        let section = facade.registry().model_limits.clone();
        let path = dir.path().join("model_limits.json");
        let model = "hosted-live-model-1861";
        let first_revision = section.snapshot().revision + 1;
        write_snapshot_limit(&path, first_revision, model, 48_000);
        section.reload();
        assert_eq!(
            section.snapshot().status,
            bamboo_config::SectionStatus::Healthy
        );

        let config = AgentLoopConfig {
            app_data_dir: Some(dir.path().to_path_buf()),
            model_limits_section: Some(section.clone()),
            provider_type: Some("copilot".into()),
            ..Default::default()
        };
        let provider = MetadataProvider {
            models: vec![ProviderModelInfo {
                id: model.into(),
                max_context_tokens: Some(128_000),
                max_input_tokens: None,
                max_output_tokens: Some(16_000),
            }],
        };
        let mut session = Session::new("hosted-live", model);
        let first = resolve_token_budget(&mut session, &config, model, &provider).await;
        assert_eq!(first.max_context_tokens, 48_000);

        // A disk edit is not authority until the host's existing watcher has
        // validated and published it. Budget resolution must not read it itself.
        write_snapshot_limit(&path, first_revision + 1, model, 72_000);
        let unpublished = resolve_token_budget(&mut session, &config, model, &provider).await;
        assert_eq!(unpublished.max_context_tokens, 48_000);
        section.reload();
        let next_round = resolve_token_budget(&mut session, &config, model, &provider).await;
        assert_eq!(next_round.max_context_tokens, 72_000);

        for corrupt in [
            "{invalid".to_string(),
            serde_json::json!({
                "schema_version": 1,
                "revision": first_revision + 2,
                "data": [{}]
            })
            .to_string(),
        ] {
            std::fs::write(&path, corrupt).unwrap();
            section.reload();
            let invalid = section.snapshot();
            assert_ne!(invalid.status, bamboo_config::SectionStatus::Healthy);
            assert!(invalid.last_error.is_some());
            assert_eq!(invalid.revision, first_revision + 1);
            let after_corruption =
                resolve_token_budget(&mut session, &config, model, &provider).await;
            assert_eq!(after_corruption.max_context_tokens, 72_000);
        }
        let auxiliary = resolve_auxiliary_token_budget(&config, model, &provider).await;
        assert_eq!(auxiliary.max_context_tokens, 72_000);

        std::fs::remove_file(&path).unwrap();
        section.reload();
        assert_ne!(
            section.snapshot().status,
            bamboo_config::SectionStatus::Healthy
        );
        let after_deletion = resolve_token_budget(&mut session, &config, model, &provider).await;
        assert_eq!(after_deletion.max_context_tokens, 72_000);

        write_snapshot_limit(&path, first_revision + 2, model, 96_000);
        section.reload();
        assert_eq!(
            section.snapshot().status,
            bamboo_config::SectionStatus::Healthy
        );
        assert!(section.snapshot().last_error.is_none());
        let repaired = resolve_token_budget(&mut session, &config, model, &provider).await;
        assert_eq!(repaired.max_context_tokens, 96_000);
        assert_eq!(
            session
                .resolved_token_budget
                .as_ref()
                .unwrap()
                .1
                .max_context_tokens,
            96_000
        );
    }

    #[tokio::test]
    async fn hosted_model_limit_sections_are_isolated_and_keep_override_precedence() {
        let first_dir = tempfile::tempdir().unwrap();
        let second_dir = tempfile::tempdir().unwrap();
        let model = "isolated-family-1861-latest";
        let mut configs = Vec::new();
        for (dir, context) in [(&first_dir, 48_000), (&second_dir, 80_000)] {
            let facade = bamboo_config::ConfigFacade::open_or_migrate(dir.path()).unwrap();
            let section = facade.registry().model_limits.clone();
            write_snapshot_limit(
                &dir.path().join("model_limits.json"),
                section.snapshot().revision + 1,
                "isolated-family-1861",
                context,
            );
            section.reload();
            configs.push(AgentLoopConfig {
                model_limits_section: Some(section),
                // Even an exact legacy entry cannot shadow the dedicated
                // section's higher-priority family pattern.
                legacy_model_limits: Some(serde_json::json!([{
                    "model_pattern": model,
                    "max_context_tokens": 160_000
                }, {
                    "model_pattern": "legacy-only-1861",
                    "max_context_tokens": 24_000
                }])),
                ..Default::default()
            });
        }
        let provider = MetadataProvider::default();
        let mut session = Session::new("isolated-model-limits", model);
        for (config, context) in configs.iter().zip([48_000, 80_000]) {
            let budget = resolve_token_budget(&mut session, config, model, &provider).await;
            assert_eq!(budget.max_context_tokens, context);
            let legacy =
                resolve_token_budget(&mut session, config, "legacy-only-1861", &provider).await;
            assert_eq!(legacy.max_context_tokens, 24_000);
        }

        let explicit =
            TokenBudget::new(20_000, 2_000, bamboo_compression::BudgetStrategy::default());
        configs[0].token_budget = Some(explicit.clone());
        let configured = resolve_token_budget(&mut session, &configs[0], model, &provider).await;
        assert_eq!(configured.max_context_tokens, 20_000);
        session.token_budget = Some(TokenBudget::new(
            12_000,
            1_000,
            bamboo_compression::BudgetStrategy::default(),
        ));
        let session_override =
            resolve_token_budget(&mut session, &configs[0], model, &provider).await;
        assert_eq!(session_override.max_context_tokens, 12_000);
    }

    #[tokio::test]
    async fn model_limits_io_failure_warns_on_every_attempt() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("model_limits.json");
        tokio::fs::create_dir(&path)
            .await
            .expect("directory forces a read error");
        let levels = Arc::new(Mutex::new(Vec::new()));
        let subscriber =
            tracing_subscriber::registry().with(TokenBudgetLevelCollector(levels.clone()));
        let _guard = tracing::subscriber::set_default(subscriber);
        let config = AgentLoopConfig::default();

        for _ in 0..2 {
            assert!(resolve_configured_model_limit(
                &config,
                "dynamic-io-error-model",
                &path,
                "chat",
            )
            .await
            .is_none());
        }

        assert_eq!(
            *levels
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            [Level::WARN, Level::WARN]
        );
    }

    #[tokio::test]
    async fn malformed_model_limits_warns_once_then_downgrades_to_debug() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("malformed-model-limits.json");
        tokio::fs::write(&path, b"{not valid json")
            .await
            .expect("write malformed fixture");
        let levels = Arc::new(Mutex::new(Vec::new()));
        let subscriber =
            tracing_subscriber::registry().with(TokenBudgetLevelCollector(levels.clone()));
        let _guard = tracing::subscriber::set_default(subscriber);
        let config = AgentLoopConfig::default();

        for _ in 0..2 {
            assert!(resolve_configured_model_limit(
                &config,
                "stable-invalid-data-model",
                &path,
                "chat",
            )
            .await
            .is_none());
        }

        assert_eq!(
            *levels
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            [Level::WARN, Level::DEBUG]
        );
    }

    // Issue #20 bug 1: `resolve_token_budget` must publish the resolved budget so
    // every downstream reader (build_context_pressure, the server context bar,
    // estimate_context_compression_exposure) observes it via
    // `effective_token_budget` instead of `None`. Per #180 the snapshot lives in the
    // non-persisted `resolved_token_budget` slot (keyed by model), NOT the
    // persisted `token_budget` override slot.
    #[tokio::test]
    async fn resolve_token_budget_publishes_resolved_budget_on_session() {
        let mut session = bamboo_agent_core::Session::new("budget-cache", "some-model");
        assert!(
            session.effective_token_budget().is_none(),
            "precondition: a fresh session has no budget"
        );

        let config = AgentLoopConfig::default();
        let provider = MetadataProvider::default();

        let resolved = resolve_token_budget(&mut session, &config, "some-model", &provider).await;

        // The persisted override slot stays empty; the snapshot holds the resolved
        // budget keyed by model, and effective_token_budget surfaces it.
        assert!(
            session.token_budget.is_none(),
            "the resolved snapshot must NOT populate the persisted override slot (#180)"
        );
        let (cached_model, cached) = session
            .resolved_token_budget
            .clone()
            .expect("resolved budget must be published on the session (#20 bug 1)");
        assert_eq!(cached_model, "some-model");
        assert_eq!(cached.max_context_tokens, resolved.max_context_tokens);
        assert_eq!(cached.max_output_tokens, resolved.max_output_tokens);
        assert_eq!(cached.safety_margin, resolved.safety_margin);
        assert_eq!(
            session.effective_token_budget().unwrap().max_context_tokens,
            resolved.max_context_tokens
        );
    }

    // #180: the resolved snapshot is `#[serde(skip)]`, so it never persists. A
    // reloaded long-lived session therefore starts with no snapshot and re-resolves
    // from the current `model_limits.json` — the exact staleness #180 fixes.
    #[tokio::test]
    async fn resolved_token_budget_is_not_persisted() {
        let mut session = bamboo_agent_core::Session::new("budget-persist", "some-model");
        let config = AgentLoopConfig::default();
        let provider = MetadataProvider::default();
        let _ = resolve_token_budget(&mut session, &config, "some-model", &provider).await;
        assert!(
            session.resolved_token_budget.is_some(),
            "runtime snapshot populated"
        );

        let json = serde_json::to_string(&session).expect("serialize");
        assert!(
            !json.contains("resolved_token_budget"),
            "the resolved snapshot must not be serialized (#180)"
        );
        let reloaded: bamboo_agent_core::Session =
            serde_json::from_str(&json).expect("deserialize");
        assert!(
            reloaded.resolved_token_budget.is_none(),
            "a reloaded session must have no resolved snapshot, so it re-resolves (#180)"
        );
    }

    // #180: a mid-session model switch updates the keyed runtime snapshot.
    #[tokio::test]
    async fn resolve_token_budget_reresolves_on_model_switch() {
        let mut session = bamboo_agent_core::Session::new("budget-switch", "model-a");
        let config = AgentLoopConfig::default();
        let provider = MetadataProvider::default();

        let _ = resolve_token_budget(&mut session, &config, "model-a", &provider).await;
        assert_eq!(session.resolved_token_budget.as_ref().unwrap().0, "model-a");

        // Switch the model: resolution refreshes and re-keys the snapshot.
        let _ = resolve_token_budget(&mut session, &config, "model-b", &provider).await;
        assert_eq!(
            session.resolved_token_budget.as_ref().unwrap().0,
            "model-b",
            "a model switch must re-resolve and re-key the cache (#180)"
        );
    }

    // A budget already present on the session is the highest-priority source and
    // must be returned verbatim (never recomputed/overwritten).
    #[tokio::test]
    async fn resolve_token_budget_prefers_existing_session_budget() {
        let mut session = bamboo_agent_core::Session::new("budget-existing", "some-model");
        let preset = TokenBudget::with_safety_margin(
            123_456,
            7_890,
            bamboo_compression::BudgetStrategy::default(),
            321,
        );
        session.token_budget = Some(preset.clone());

        let config = AgentLoopConfig::default();
        let provider = MetadataProvider::default();

        let resolved = resolve_token_budget(&mut session, &config, "some-model", &provider).await;
        assert_eq!(resolved.max_context_tokens, 123_456);
        assert_eq!(resolved.max_output_tokens, 7_890);
        assert_eq!(resolved.safety_margin, preset.safety_margin);
        // Still exactly the preset value on the session.
        assert_eq!(
            session.token_budget.as_ref().unwrap().max_context_tokens,
            123_456
        );
    }

    #[derive(Default)]
    struct MetadataProvider {
        models: Vec<ProviderModelInfo>,
    }

    #[async_trait]
    impl LLMProvider for MetadataProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<Pin<Box<dyn Stream<Item = Result<LLMChunk>> + Send>>> {
            Ok(Box::pin(stream::empty()))
        }

        async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
            Ok(self.models.clone())
        }
    }

    #[tokio::test]
    async fn unknown_limits_use_provider_defaults_until_an_override_is_saved() {
        let dir = tempfile::tempdir().unwrap();
        let model = "metadata-free-model";
        let mut session = Session::new("default-model-limit", model);
        let config = AgentLoopConfig {
            app_data_dir: Some(dir.path().to_path_buf()),
            provider_name: Some("compatible-route".into()),
            ..Default::default()
        };
        let provider = MetadataProvider {
            models: vec![ProviderModelInfo::from_id(model)],
        };

        let fallback = resolve_token_budget(&mut session, &config, model, &provider).await;
        assert_eq!(fallback.max_context_tokens, 475_000);
        assert_eq!(fallback.joint_context_limit(), None);
        assert_eq!(fallback.output_token_limit(), None);
        assert_eq!(fallback.max_request_input_tokens(), 465_500);

        let path = model_limits_path(&config);
        let stored = r#"[{"model_pattern":"metadata-free-model","max_context_tokens":1000000,"max_output_tokens":32000}]"#;
        tokio::fs::write(&path, stored).await.unwrap();
        let saved = resolve_token_budget(&mut session, &config, model, &provider).await;
        assert_eq!(saved.max_output_tokens, 32_000);
        assert_eq!(tokio::fs::read_to_string(path).await.unwrap(), stored);
    }

    struct MutableMetadataProvider {
        max_context_tokens: AtomicU32,
        max_output_tokens: AtomicU32,
    }

    #[async_trait]
    impl LLMProvider for MutableMetadataProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<Pin<Box<dyn Stream<Item = Result<LLMChunk>> + Send>>> {
            Ok(Box::pin(stream::empty()))
        }

        async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
            Ok(vec![ProviderModelInfo {
                id: "dynamic-model-limit-763".to_string(),
                max_context_tokens: Some(self.max_context_tokens.load(Ordering::SeqCst)),
                max_input_tokens: None,
                max_output_tokens: Some(self.max_output_tokens.load(Ordering::SeqCst)),
            }])
        }
    }

    #[tokio::test]
    async fn same_model_limit_is_refreshed_each_round_without_session_reload() {
        let mut session =
            bamboo_agent_core::Session::new("dynamic-limit", "dynamic-model-limit-763");
        let config = AgentLoopConfig {
            provider_type: Some("copilot".to_string()),
            ..Default::default()
        };
        let provider = MutableMetadataProvider {
            max_context_tokens: AtomicU32::new(64_000),
            max_output_tokens: AtomicU32::new(8_000),
        };

        let first =
            resolve_token_budget(&mut session, &config, "dynamic-model-limit-763", &provider).await;
        assert_eq!(first.max_context_tokens, 64_000);
        assert_eq!(first.max_output_tokens, 8_000);

        provider.max_context_tokens.store(96_000, Ordering::SeqCst);
        provider.max_output_tokens.store(12_000, Ordering::SeqCst);
        let refreshed =
            resolve_token_budget(&mut session, &config, "dynamic-model-limit-763", &provider).await;

        assert_eq!(refreshed.max_context_tokens, 96_000);
        assert_eq!(refreshed.max_output_tokens, 12_000);
        assert_eq!(
            session
                .resolved_token_budget
                .as_ref()
                .expect("latest runtime snapshot")
                .1
                .max_context_tokens,
            96_000
        );
    }

    #[tokio::test]
    async fn revisioned_model_limit_edit_refreshes_same_running_session() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("model_limits.json");
        let write_limit = |revision: u64, context: u32, output: u32| {
            let path = path.clone();
            async move {
                tokio::fs::write(
                    path,
                    serde_json::to_vec_pretty(&serde_json::json!({
                        "schema_version": 1,
                        "revision": revision,
                        "data": [{
                            "model_pattern": "live-sidecar-model-763",
                            "max_context_tokens": context,
                            "max_output_tokens": output,
                            "safety_margin": 500
                        }]
                    }))
                    .expect("serialize model-limit envelope"),
                )
                .await
                .expect("write model-limit envelope");
            }
        };
        write_limit(1, 64_000, 8_000).await;

        let mut session = bamboo_agent_core::Session::new("live-sidecar", "live-sidecar-model-763");
        let config = AgentLoopConfig::default();
        let provider = MetadataProvider::default();
        let first = resolve_token_budget_with_model_limits_path(
            &mut session,
            &config,
            "live-sidecar-model-763",
            &provider,
            &path,
            true,
        )
        .await;
        assert_eq!(first.max_context_tokens, 64_000);
        assert_eq!(first.max_output_tokens, 8_000);

        write_limit(2, 96_000, 12_000).await;
        let refreshed = resolve_token_budget_with_model_limits_path(
            &mut session,
            &config,
            "live-sidecar-model-763",
            &provider,
            &path,
            true,
        )
        .await;

        assert_eq!(refreshed.max_context_tokens, 96_000);
        assert_eq!(refreshed.max_output_tokens, 12_000);
        assert_eq!(
            session
                .resolved_token_budget
                .as_ref()
                .expect("latest runtime snapshot")
                .1
                .max_context_tokens,
            96_000
        );
    }

    #[tokio::test]
    async fn runtime_reads_model_limits_from_the_instance_app_data_dir() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("model_limits.json");
        tokio::fs::write(
            &path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "schema_version": 1,
                "revision": 1,
                "data": [{
                    "model_pattern": "instance-data-dir-model-763",
                    "max_context_tokens": 72_000,
                    "max_output_tokens": 9_000,
                    "safety_margin": 600
                }]
            }))
            .expect("serialize instance model limits"),
        )
        .await
        .expect("write instance model limits");

        let config = AgentLoopConfig {
            app_data_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let provider = MetadataProvider::default();
        let mut session =
            bamboo_agent_core::Session::new("instance-data-dir", "instance-data-dir-model-763");

        let budget = resolve_token_budget(
            &mut session,
            &config,
            "instance-data-dir-model-763",
            &provider,
        )
        .await;

        assert_eq!(budget.max_context_tokens, 72_000);
        assert_eq!(budget.max_output_tokens, 9_000);
        assert_eq!(budget.safety_margin, 600);
    }

    #[tokio::test]
    async fn dedicated_partial_pattern_outranks_exact_provider_metadata() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("model_limits.json");
        tokio::fs::write(
            &path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "schema_version": 1,
                "revision": 7,
                "data": [{
                    "model_pattern": "configured-family-763",
                    "max_context_tokens": 48_000,
                    "max_output_tokens": 6_000,
                    "safety_margin": 500
                }]
            }))
            .expect("serialize model-limit envelope"),
        )
        .await
        .expect("write model-limit envelope");

        let mut session =
            bamboo_agent_core::Session::new("configured-over-provider", "configured-family-763-v2");
        let config = AgentLoopConfig {
            provider_type: Some("copilot".to_string()),
            ..Default::default()
        };
        let provider = MetadataProvider {
            models: vec![ProviderModelInfo {
                id: "configured-family-763-v2".to_string(),
                max_context_tokens: Some(128_000),
                max_input_tokens: None,
                max_output_tokens: Some(16_000),
            }],
        };

        let budget = resolve_token_budget_with_model_limits_path(
            &mut session,
            &config,
            "configured-family-763-v2",
            &provider,
            &path,
            true,
        )
        .await;

        assert_eq!(budget.max_context_tokens, 48_000);
        assert_eq!(budget.max_output_tokens, 6_000);
        assert_eq!(budget.safety_margin, 500);
    }

    #[tokio::test]
    async fn legacy_limit_is_used_when_dedicated_sidecar_has_no_match() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing_path = dir.path().join("model_limits.json");
        let model = "legacy-chat-model-763";
        let config = AgentLoopConfig {
            legacy_model_limits: Some(serde_json::json!([{
                "model_pattern": model,
                "max_context_tokens": 24_000,
                "max_output_tokens": 4_000,
                "safety_margin": 400
            }])),
            ..Default::default()
        };
        let provider = MetadataProvider::default();
        let mut session = bamboo_agent_core::Session::new("legacy-chat-limit", model);

        let budget = resolve_token_budget_with_model_limits_path(
            &mut session,
            &config,
            model,
            &provider,
            &missing_path,
            true,
        )
        .await;

        assert_eq!(budget.max_context_tokens, 24_000);
        assert_eq!(budget.max_output_tokens, 4_000);
        assert_eq!(budget.safety_margin, 400);
    }

    #[tokio::test]
    async fn resolve_provider_runtime_limit_uses_selected_route_metadata() {
        let config = AgentLoopConfig {
            provider_name: Some("configured-route".to_string()),
            ..Default::default()
        };

        let provider = MetadataProvider {
            models: vec![ProviderModelInfo {
                id: "gpt-5.3-codex".to_string(),
                max_context_tokens: Some(222_000),
                max_input_tokens: Some(200_000),
                max_output_tokens: Some(33_000),
            }],
        };

        let limit = resolve_provider_runtime_limit(&config, &provider, "gpt-5.3-codex")
            .await
            .expect("selected provider metadata should resolve");
        assert_eq!(limit.max_context_tokens, Some(222_000));
        assert_eq!(limit.max_input_tokens, Some(200_000));
        assert_eq!(limit.max_output_tokens, Some(33_000));
    }

    #[tokio::test]
    async fn resolve_provider_runtime_limit_uses_no_catalog_for_unconfigured_provider() {
        let config = AgentLoopConfig::default();
        let provider = MetadataProvider {
            models: vec![ProviderModelInfo {
                id: "gpt-5.3-codex".to_string(),
                max_context_tokens: Some(222_000),
                max_input_tokens: None,
                max_output_tokens: Some(33_000),
            }],
        };

        let limit = resolve_provider_runtime_limit(&config, &provider, "gpt-5.3-codex").await;
        assert!(limit.is_none());
    }

    #[tokio::test]
    async fn resolve_provider_runtime_limit_preserves_an_output_only_record() {
        let config = AgentLoopConfig {
            provider_type: Some("openai".to_string()),
            ..Default::default()
        };

        let provider = MetadataProvider {
            models: vec![ProviderModelInfo {
                id: "gpt-5.3-codex".to_string(),
                max_context_tokens: None,
                max_input_tokens: None,
                max_output_tokens: Some(33_000),
            }],
        };

        let limit = resolve_provider_runtime_limit(&config, &provider, "gpt-5.3-codex")
            .await
            .unwrap();
        assert_eq!(limit.max_context_tokens, None);
        assert_eq!(limit.max_output_tokens, Some(33_000));
    }

    #[test]
    fn model_window_intersects_operator_and_provider_limits_independently() {
        let explicit = ModelLimit {
            model_pattern: "same-model".into(),
            max_context_tokens: 128_000,
            max_output_tokens: Some(65_536),
            safety_margin: Some(1_000),
        };
        let provider = ProviderModelInfo {
            id: "same-model".into(),
            max_context_tokens: Some(96_000),
            max_input_tokens: Some(67_000),
            max_output_tokens: Some(48_000),
        };
        let resolved = resolve_window(Some(&explicit), Some(&provider), WindowMode::AgentRound);
        let limits = resolved.chat_limits();
        assert!(!limits.context_window_is_estimate);
        assert_eq!(limits.max_input_tokens, Some(67_000));
        assert_eq!(limits.max_output_tokens, Some(48_000));
        assert_eq!(limits.output_limit_source, OutputLimitSource::Reported);
        let budget = resolved.budget;
        assert_eq!(budget.max_context_tokens, 96_000);
        assert_eq!(budget.max_request_input_tokens(), 66_000);
        assert_eq!(budget.output_limit_for_input(10_000), 48_000);
        assert_eq!(budget.output_limit_for_input(61_000), 34_000);
        assert_eq!(budget.output_limit_for_input(67_000), 0);
    }

    #[test]
    fn omitted_output_respects_route_ceilings_without_a_legacy_toggle() {
        let mut configured = ModelLimit::new("fixture-model", 256_000);
        configured.safety_margin = Some(1_000);
        let automatic = resolve_window(Some(&configured), None, WindowMode::AgentRound);
        assert_eq!(automatic.chat_limits().max_output_tokens, None);
        assert_eq!(
            automatic.chat_limits().output_limit_source,
            OutputLimitSource::Unknown
        );
        assert_eq!(automatic.budget.output_limit_for_input(32_000), 223_000);

        assert_eq!(automatic.budget.max_request_input_tokens(), 254_000);
        assert_eq!(automatic.budget.output_limit_for_input(255_000), 0);

        let mut reported = ProviderModelInfo {
            id: "fixture-model".into(),
            max_context_tokens: Some(160_000),
            max_input_tokens: Some(110_000),
            max_output_tokens: Some(80_000),
        };
        let with_metadata =
            resolve_window(Some(&configured), Some(&reported), WindowMode::AgentRound);
        let with_metadata = with_metadata.budget;
        assert_eq!(with_metadata.output_limit_for_input(32_000), 80_000);
        assert_eq!(with_metadata.output_limit_for_input(108_000), 51_000);
        assert_eq!(with_metadata.output_limit_for_input(110_000), 0);

        reported.max_output_tokens = None;
        let joint_only = resolve_window(Some(&configured), Some(&reported), WindowMode::AgentRound);
        assert_eq!(joint_only.budget.output_limit_for_input(32_000), 127_000);

        let child = resolve_window(Some(&configured), None, WindowMode::Child);
        assert_eq!(child.budget.output_token_limit(), None);
        assert_eq!(child.budget.max_request_input_tokens(), 254_000);
    }

    #[tokio::test]
    async fn resolve_provider_runtime_limit_returns_none_on_model_info_error() {
        struct FailingProvider;

        #[async_trait]
        impl LLMProvider for FailingProvider {
            async fn chat_stream(
                &self,
                _messages: &[Message],
                _tools: &[ToolSchema],
                _max_output_tokens: Option<u32>,
                _model: &str,
            ) -> Result<Pin<Box<dyn Stream<Item = Result<LLMChunk>> + Send>>> {
                Ok(Box::pin(stream::empty()))
            }

            async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
                Err(LLMError::Api("boom".to_string()))
            }
        }

        let config = AgentLoopConfig {
            provider_type: Some("copilot".to_string()),
            ..Default::default()
        };

        let limit =
            resolve_provider_runtime_limit(&config, &FailingProvider, "gpt-5.3-codex").await;
        assert!(limit.is_none());
    }

    #[tokio::test]
    async fn auxiliary_budget_uses_exact_selected_provider_model_metadata() {
        let config = AgentLoopConfig {
            provider_type: Some("openai".to_string()),
            ..Default::default()
        };
        let provider = MetadataProvider {
            models: vec![ProviderModelInfo {
                id: "summary-model-763".to_string(),
                max_context_tokens: Some(32_000),
                max_input_tokens: None,
                max_output_tokens: Some(6_000),
            }],
        };

        let budget = resolve_auxiliary_token_budget(&config, "summary-model-763", &provider).await;
        assert_eq!(budget.max_context_tokens, 32_000);
        assert_eq!(budget.max_output_tokens, 6_000);
        assert_eq!(budget.safety_margin, 1_000);
    }

    #[tokio::test]
    async fn auxiliary_budget_honors_legacy_model_limit_when_dedicated_file_is_absent() {
        let model = "legacy-summary-model-763-no-user-file-collision";
        let config = AgentLoopConfig {
            legacy_model_limits: Some(serde_json::json!([
                {
                    "model_pattern": model,
                    "max_context_tokens": 12_345,
                    "max_output_tokens": 2_345,
                    "safety_margin": 345
                }
            ])),
            ..Default::default()
        };
        let provider = MetadataProvider::default();

        let budget = resolve_auxiliary_token_budget(&config, model, &provider).await;
        assert_eq!(budget.max_context_tokens, 12_345);
        assert_eq!(budget.max_output_tokens, 2_345);
        assert_eq!(budget.safety_margin, 345);
    }

    #[tokio::test]
    async fn auxiliary_budget_intersects_user_pattern_and_provider_input_ceiling() {
        let config = AgentLoopConfig {
            legacy_model_limits: Some(serde_json::json!([
                {
                    "model_pattern": "summary-family-763",
                    "max_context_tokens": 16_000,
                    "max_output_tokens": 3_000,
                    "safety_margin": 500
                }
            ])),
            ..Default::default()
        };
        let provider = MetadataProvider {
            models: vec![ProviderModelInfo {
                id: "summary-family-763-latest".to_string(),
                max_context_tokens: Some(64_000),
                max_input_tokens: Some(8_500),
                max_output_tokens: Some(8_000),
            }],
        };

        let budget =
            resolve_auxiliary_token_budget(&config, "summary-family-763-latest", &provider).await;
        assert_eq!(budget.max_context_tokens, 16_000);
        assert_eq!(budget.max_output_tokens, 3_000);
        assert_eq!(budget.safety_margin, 500);
        assert_eq!(budget.input_ceiling(), 8_000);
    }

    #[tokio::test]
    async fn auxiliary_budget_does_not_invent_an_input_or_output_limit() {
        let config = AgentLoopConfig::default();
        let provider = MetadataProvider::default();

        let budget = resolve_auxiliary_token_budget(
            &config,
            "definitely-unknown-summary-model-763",
            &provider,
        )
        .await;
        assert_eq!(budget.max_input_tokens, None);
        assert_eq!(budget.max_context_tokens, DEFAULT_MAX_CONTEXT_TOKENS);
        assert_eq!(budget.joint_context_limit(), None);
        assert_eq!(budget.output_token_limit(), None);
    }
}
