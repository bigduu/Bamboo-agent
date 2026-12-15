//! Single, explicit boundary between **global** and **session-bound** model
//! configuration.
//!
//! The product configures models for many distinct *areas* (chat, fast,
//! task-summary, memory-background, vision, sub-agent, …). The scope rules are:
//!
//! - **Session-bound** — ONLY the main *chat* model + its effective reasoning
//!   effort. A session may override these; they cascade `session → request →
//!   selected chat role → provider default` (see `session_app::execute`).
//! - **Global** — every *auxiliary* area (fast, task-summary, memory-background,
//!   vision, sub-agent), including each area's optional reasoning effort. These
//!   are read from server config (`defaults.<area>` with fast/chat fallback)
//!   and **must never be read from a session**.
//!
//! This module is the one place that enforces that split. The resolver here
//! takes no [`Session`](bamboo_domain::Session) and *cannot* — so an auxiliary
//! area model can't accidentally start tracking a per-session override. The
//! underlying per-area logic lives in [`crate::model_config_helper`]; this layer
//! groups the auxiliary trio that ~8 call sites previously resolved by hand.

use std::sync::Arc;

use bamboo_domain::reasoning::ReasoningEffort;
use bamboo_domain::ProviderModelRef;
use bamboo_llm::{Config, ProviderRegistry, ResolvedModel};

use crate::model_config_helper::{
    resolve_background_model, resolve_fast_model, resolve_fast_model_for_runner,
    resolve_planning_model, resolve_search_model, resolve_subagent_model, resolve_vision_model,
    try_resolve_task_summary_model,
};

#[cfg(test)]
#[path = "model_areas_live_tests.rs"]
mod live_tests;

/// The auxiliary (non-chat) models, all resolved from **global** config for a
/// given provider routing key. None of these are session-bound.
///
/// Each `*_ref` is the effective [`ProviderModelRef`] after the same fallback
/// chain as its resolved model (or `None` without role references), kept alongside the
/// provider so snapshot callers never lose the winning role's reasoning policy.
pub struct GlobalAreaModels {
    /// Fast/cheap model — title generation, lightweight tasks.
    pub fast: Option<ResolvedModel>,
    pub fast_ref: Option<ProviderModelRef>,
    /// Memory/background model — reflection, background memory work.
    pub background: Option<ResolvedModel>,
    pub background_ref: Option<ProviderModelRef>,
    /// Task-summary model — conversation/task summarization and compression.
    pub summarization: Option<ResolvedModel>,
    pub summarization_ref: Option<ProviderModelRef>,
    /// An explicit configured route failed admission. Compression must report
    /// this failure instead of treating it as an unset role and falling back.
    pub summarization_error: Option<String>,
}

/// Resolve the auxiliary area models from **global** config.
///
/// `provider_name` is only the routing/fallback key (request's provider, or the
/// globally active provider). It selects *which provider's* global config to
/// fall back to when an area is unconfigured — it is never a session value, and
/// `defaults.<area>` (when set) wins regardless of it.
///
/// Deliberately takes no `Session`: auxiliary models are global by design.
pub fn resolve_global_area_models(
    config: &Config,
    provider_name: &str,
    provider_registry: &Arc<ProviderRegistry>,
) -> GlobalAreaModels {
    let refs = config.defaults.as_ref().map(|defaults| {
        let fast = defaults.fast.as_ref().unwrap_or(&defaults.chat);
        (
            fast.clone(),
            defaults.memory_background.as_ref().unwrap_or(fast).clone(),
        )
    });
    let (summarization, summarization_error) =
        match try_resolve_task_summary_model(config, provider_name, provider_registry) {
            Ok(model) => (model, None),
            Err(error) => {
                tracing::warn!(%error, "Configured task-summary route is unavailable");
                (None, Some(error.to_string()))
            }
        };
    GlobalAreaModels {
        fast: resolve_fast_model(config, provider_name, provider_registry),
        fast_ref: refs.as_ref().map(|(fast, _)| fast.clone()),
        background: resolve_background_model(config, provider_name, provider_registry),
        background_ref: refs.map(|(_, background)| background),
        summarization,
        summarization_ref: config.defaults.as_ref().map(|defaults| {
            defaults
                .task_summary
                .as_ref()
                .or(defaults.fast.as_ref())
                .unwrap_or(&defaults.chat)
                .clone()
        }),
        summarization_error,
    }
}

/// Preserve a run's other auxiliary selections while resolving its background
/// model and provider from the current config at every round. A busy config
/// or a rejected route yields no background model for that round.
#[doc(hidden)]
pub fn live_background_model_resolver(
    config: Arc<tokio::sync::RwLock<Config>>,
    registry: Arc<ProviderRegistry>,
    provider_name: String,
    fixed: crate::AuxiliaryModelConfig,
) -> Arc<dyn Fn() -> crate::AuxiliaryModelConfig + Send + Sync> {
    Arc::new(move || {
        let background = if provider_name.is_empty() {
            None
        } else {
            config
                .try_read()
                .ok()
                .and_then(|current| resolve_background_model(&current, &provider_name, &registry))
        };
        let mut models = fixed.clone();
        models.background_model_name = background.as_ref().map(|model| model.model_name.clone());
        models.background_model_provider = background.map(|model| model.provider);
        models
    })
}

/// Resolve a Connect resume's summary and background from one live Config
/// snapshot. Rejected summary roles remain errors; an absent role stays unset.
#[doc(hidden)]
pub fn live_resume_auxiliary_resolver(
    config: Arc<tokio::sync::RwLock<Config>>,
    registry: Arc<ProviderRegistry>,
    provider_name: String,
) -> crate::runtime::config::ResumeAuxiliaryResolver {
    Arc::new(move || {
        if provider_name.is_empty() {
            return (
                Err(bamboo_llm::LLMError::Api(
                    "Connect resume provider is unavailable".into(),
                )),
                None,
            );
        }
        let Ok(current) = config.try_read() else {
            return (
                Err(bamboo_llm::LLMError::Api(
                    "Live model configuration is unavailable for Connect resume".into(),
                )),
                None,
            );
        };
        let summary = try_resolve_task_summary_model(&current, &provider_name, &registry);
        let background = resolve_background_model(&current, &provider_name, &registry);
        (summary, background)
    })
}

// Only named, configured routes can be recognized after restart. Compute
// the fingerprint under the same config read as the resolved role.
fn summary_route_digest(config: &Config) -> Option<[u8; 32]> {
    use sha2::{Digest, Sha256};
    let defaults = config.defaults.as_ref()?;
    let target = defaults
        .task_summary
        .as_ref()
        .or(defaults.fast.as_ref())
        .unwrap_or(&defaults.chat);
    let instance = config.provider_instances.get(&target.provider)?;
    let bytes = serde_json::to_vec(&(
        target,
        &instance.provider_type,
        &instance.base_url,
        instance.reasoning_effort,
        &instance.responses_only_models,
        &instance.request_overrides,
        &instance.extra,
        &instance.credential_ref,
    ))
    .ok()?;
    Some(Sha256::digest(bytes).into())
}

/// Resolve all live auxiliary routes using one authoritative config read.
/// A busy lock or missing provider key fails closed instead of reusing an older
/// snapshot or treating unavailable routes as unset.
#[doc(hidden)]
pub fn live_auxiliary_model_resolver(
    config: Arc<tokio::sync::RwLock<Config>>,
    registry: Arc<ProviderRegistry>,
    provider_name: String,
) -> Arc<dyn Fn() -> crate::AuxiliaryModelConfig + Send + Sync> {
    Arc::new(move || {
        let current = if provider_name.trim().is_empty() {
            None
        } else {
            config.try_read().ok()
        };
        let Some(current) = current else {
            let (fast_model_name, fast_model_provider) =
                resolve_fast_model_for_runner(None, &provider_name, &registry);
            return crate::AuxiliaryModelConfig {
                fast_model_name,
                fast_model_provider,
                summarization_model_error: Some(
                    "Live model configuration or provider key is unavailable".into(),
                ),
                ..Default::default()
            };
        };

        let (fast_model_name, fast_model_provider) =
            resolve_fast_model_for_runner(Some(&current), &provider_name, &registry);
        let background = resolve_background_model(&current, &provider_name, &registry);
        let planning = resolve_planning_model(&current, &provider_name, &registry);
        let search = resolve_search_model(&current, &provider_name, &registry);
        let (summary, summarization_model_error) =
            match try_resolve_task_summary_model(&current, &provider_name, &registry) {
                Ok(summary) => (summary, None),
                Err(error) => (None, Some(error.to_string())),
            };

        crate::AuxiliaryModelConfig {
            fast_model_name,
            fast_model_provider,
            background_model_name: background.as_ref().map(|model| model.model_name.clone()),
            background_model_provider: background.map(|model| model.provider),
            planning_model_name: planning.map(|model| model.model_name),
            search_model_name: search.map(|model| model.model_name),
            summarization_model_name: summary.as_ref().map(|model| model.model_name.clone()),
            summarization_model_provider: summary.map(|model| model.provider),
            summarization_model_error,
            summarization_route_digest: summary_route_digest(&current),
        }
    })
}

/// Vision model — **global**. Resolved on demand (only when a request actually
/// carries an image), so it is not part of [`GlobalAreaModels`]'s eager trio.
/// Still global-only: takes no session. `provider_name` is the fallback key.
pub fn resolve_global_vision_model(
    config: &Config,
    provider_name: &str,
    provider_registry: &Arc<ProviderRegistry>,
) -> Option<ResolvedModel> {
    resolve_vision_model(config, provider_name, provider_registry)
}

/// Sub-agent model for a given subagent type — **global**. Resolved on demand
/// at spawn time. Global-only: takes no session. `provider_name` is the
/// fallback key; `subagent_type` selects a per-type override under
/// `defaults.subagent_models`.
pub fn resolve_global_subagent_model(
    config: &Config,
    provider_name: &str,
    provider_registry: &Arc<ProviderRegistry>,
    subagent_type: &str,
) -> Option<ResolvedModel> {
    resolve_subagent_model(config, provider_name, provider_registry, subagent_type)
}

/// The source layer a resolved reasoning effort came from. Surfaced in session
/// metadata (`reasoning_effort_source`) for observability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReasoningEffortSource {
    Session,
    Request,
    ModelDefault,
    ProviderDefault,
    None,
}

impl ReasoningEffortSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Request => "request",
            Self::ModelDefault => "model_default",
            Self::ProviderDefault => "provider_default",
            Self::None => "none",
        }
    }
}

/// The single reasoning-effort cascade:
/// `session → request → selected model role → provider default`.
///
/// Returns `None` when nothing is configured (so non-reasoning models send no
/// reasoning parameter). When a *concrete* terminal value is required (e.g. the
/// UI display), callers should fall back to
/// [`bamboo_domain::DEFAULT_REASONING_EFFORT`] — that is the one canonical
/// `"medium"`, not a level hardcoded at the call site.
pub fn resolve_effective_reasoning_effort(
    session_effort: Option<ReasoningEffort>,
    request_effort: Option<ReasoningEffort>,
    model_default: Option<ReasoningEffort>,
    provider_default: Option<ReasoningEffort>,
) -> (Option<ReasoningEffort>, ReasoningEffortSource) {
    if let Some(effort) = session_effort {
        (Some(effort), ReasoningEffortSource::Session)
    } else if let Some(effort) = request_effort {
        (Some(effort), ReasoningEffortSource::Request)
    } else if let Some(effort) = model_default {
        (Some(effort), ReasoningEffortSource::ModelDefault)
    } else if let Some(effort) = provider_default {
        (Some(effort), ReasoningEffortSource::ProviderDefault)
    } else {
        (None, ReasoningEffortSource::None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_route_digest_tracks_only_the_effective_configured_route() {
        let mut config = Config::default();
        config.defaults = Some(
            serde_json::from_value(serde_json::json!({
                "chat": {"provider": "chat", "model": "main"},
                "fast": {"provider": "fast", "model": "small"}
            }))
            .unwrap(),
        );
        assert!(summary_route_digest(&config).is_none());
        config.provider_instances.insert(
            "fast".into(),
            serde_json::from_value(serde_json::json!({"provider_type": "openai"})).unwrap(),
        );
        let initial = summary_route_digest(&config).unwrap();
        config.defaults.as_mut().unwrap().chat.model = "unrelated".into();
        assert_eq!(summary_route_digest(&config), Some(initial));
        config
            .provider_instances
            .get_mut("fast")
            .unwrap()
            .reasoning_effort = Some(bamboo_domain::ReasoningEffort::High);
        let changed = summary_route_digest(&config).unwrap();
        assert_ne!(initial, changed);
        config.provider_instances.get_mut("fast").unwrap().base_url =
            Some("https://other.invalid/v1".into());
        assert_ne!(summary_route_digest(&config), Some(changed));
        config.defaults.as_mut().unwrap().task_summary =
            Some(ProviderModelRef::new("unknown", "small"));
        assert!(summary_route_digest(&config).is_none());
    }

    macro_rules! test_config {
        (@assign $config:ident, providers, $value:expr) => { *$config.providers_mut() = $value; };
        (@assign $config:ident, memory, $value:expr) => { *$config.memory_mut() = $value; };
        (@assign $config:ident, subagents, $value:expr) => { *$config.subagents_mut() = $value; };
        (@assign $config:ident, $field:ident, $value:expr) => { $config.$field = $value; };
        ($($field:ident: $value:expr),* $(,)?) => {{
            let mut config = Config::default();
            $(test_config!(@assign config, $field, $value);)*
            config
        }};
    }
    use bamboo_agent_core::tools::ToolSchema;
    use bamboo_agent_core::Message;
    use bamboo_config::{DefaultsConfig, FeatureFlags};
    use bamboo_config::{OpenAIConfig, ProviderConfigs};
    use bamboo_domain::{Session, DEFAULT_REASONING_EFFORT};
    use bamboo_llm::{LLMError, LLMProvider, LLMStream};
    use std::collections::HashMap;

    struct NoopProvider;

    #[async_trait::async_trait]
    impl LLMProvider for NoopProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            Err(LLMError::Api("noop".to_string()))
        }
    }

    fn test_registry() -> Arc<ProviderRegistry> {
        let mut providers: HashMap<String, Arc<dyn LLMProvider>> = HashMap::new();
        providers.insert("openai".to_string(), Arc::new(NoopProvider));
        Arc::new(ProviderRegistry::new(providers, "openai".to_string()))
    }

    fn defaults_with_all_areas() -> DefaultsConfig {
        DefaultsConfig {
            chat: ProviderModelRef::new("openai", "gpt-chat"),
            fast: Some(ProviderModelRef::new("openai", "gpt-fast")),
            task_summary: Some(ProviderModelRef::new("openai", "gpt-summary")),
            vision: Some(ProviderModelRef::new("openai", "gpt-vision")),
            memory_background: Some(ProviderModelRef::new("openai", "gpt-memory")),
            planning: None,
            search: None,
            code_review: None,
            work_review: None,
            sub_agent: Some(ProviderModelRef::new("openai", "gpt-sub")),
            subagent_models: HashMap::new(),
        }
    }

    fn config_with_defaults(defaults: DefaultsConfig) -> Config {
        test_config! {
            provider: "openai".to_string(),
            features: FeatureFlags {
                provider_model_ref: true,
                ..Default::default()
            },
            defaults: Some(defaults),
        }
    }

    // ---- Global area models read from defaults.<area> ----

    #[test]
    fn global_area_models_read_each_area_from_its_own_default() {
        let config = config_with_defaults(defaults_with_all_areas());
        let areas = resolve_global_area_models(&config, "openai", &test_registry());

        assert_eq!(
            areas.fast.as_ref().map(|m| m.model_name.as_str()),
            Some("gpt-fast")
        );
        assert_eq!(
            areas.summarization.as_ref().map(|m| m.model_name.as_str()),
            Some("gpt-summary")
        );
        assert_eq!(
            areas.background.as_ref().map(|m| m.model_name.as_str()),
            Some("gpt-memory")
        );
        // The kept refs match the configured defaults.
        assert_eq!(
            areas.fast_ref,
            Some(ProviderModelRef::new("openai", "gpt-fast"))
        );
        assert_eq!(
            areas.summarization_ref,
            Some(ProviderModelRef::new("openai", "gpt-summary"))
        );
        assert_eq!(
            areas.background_ref,
            Some(ProviderModelRef::new("openai", "gpt-memory"))
        );
    }

    /// The core invariant the user asked for: auxiliary models are GLOBAL —
    /// they do not change with the session. We resolve once, then again after
    /// constructing a session that picks a totally different chat model, and
    /// assert the auxiliary models are byte-for-byte identical. (The resolver
    /// has no `Session` parameter, so this is also enforced at compile time;
    /// this test guards against a future signature change.)
    #[test]
    fn global_area_models_are_independent_of_any_session() {
        let config = config_with_defaults(defaults_with_all_areas());
        let registry = test_registry();

        let before = resolve_global_area_models(&config, "openai", &registry);

        // A session whose chat model is something exotic must not influence aux.
        let mut session = Session::new("s1", "some-exotic-session-model");
        session.model_ref = Some(ProviderModelRef::new("openai", "some-exotic-session-model"));
        session.reasoning_effort = Some(ReasoningEffort::Max);
        let _ = &session; // it is intentionally NOT passed to the resolver

        let after = resolve_global_area_models(&config, "openai", &registry);

        assert_eq!(
            before.fast.as_ref().map(|m| m.model_name.clone()),
            after.fast.as_ref().map(|m| m.model_name.clone())
        );
        assert_eq!(
            before.background.as_ref().map(|m| m.model_name.clone()),
            after.background.as_ref().map(|m| m.model_name.clone())
        );
        assert_eq!(
            before.summarization.as_ref().map(|m| m.model_name.clone()),
            after.summarization.as_ref().map(|m| m.model_name.clone())
        );
        // And definitely not the session's chat model.
        assert_ne!(
            after.fast.as_ref().map(|m| m.model_name.as_str()),
            Some("some-exotic-session-model")
        );
    }

    #[test]
    fn vision_model_is_global_from_defaults() {
        let config = config_with_defaults(defaults_with_all_areas());
        let vision = resolve_global_vision_model(&config, "openai", &test_registry());
        assert_eq!(
            vision.as_ref().map(|m| m.model_name.as_str()),
            Some("gpt-vision")
        );
    }

    #[test]
    fn subagent_model_is_global_from_defaults() {
        let config = config_with_defaults(defaults_with_all_areas());
        // No per-type override → falls back to defaults.sub_agent (global).
        let sub = resolve_global_subagent_model(&config, "openai", &test_registry(), "coder");
        assert_eq!(sub.as_ref().map(|m| m.model_name.as_str()), Some("gpt-sub"));
    }

    #[test]
    fn background_falls_back_to_fast_when_memory_background_unset() {
        let mut defaults = defaults_with_all_areas();
        defaults.memory_background = None;
        let config = config_with_defaults(defaults);

        let areas = resolve_global_area_models(&config, "openai", &test_registry());
        // memory_background unset → falls back to defaults.fast.
        assert_eq!(
            areas.background.as_ref().map(|m| m.model_name.as_str()),
            Some("gpt-fast")
        );
        assert_eq!(
            areas.background_ref,
            Some(ProviderModelRef::new("openai", "gpt-fast"))
        );
    }

    #[test]
    fn global_area_refs_keep_the_fallback_models_reasoning_effort() {
        let mut defaults = defaults_with_all_areas();
        defaults.chat = defaults.chat.with_reasoning_effort(ReasoningEffort::Max);
        defaults.fast = None;
        defaults.memory_background = None;
        defaults.task_summary = None;
        let expected = defaults.chat.clone();
        let config = config_with_defaults(defaults);

        let areas = resolve_global_area_models(&config, "openai", &test_registry());

        assert_eq!(areas.fast_ref, Some(expected.clone()));
        assert_eq!(areas.background_ref, Some(expected.clone()));
        assert_eq!(areas.summarization_ref, Some(expected));
    }

    #[test]
    fn legacy_mode_resolves_fast_from_provider_config() {
        // Flag OFF: no `defaults`, fast comes from the provider's global config.
        let config = test_config! {
            provider: "openai".to_string(),
            features: FeatureFlags {
                provider_model_ref: false,
                ..Default::default()
            },
            defaults: None,
            providers: ProviderConfigs {
                openai: Some(OpenAIConfig {
                    api_key: "test".to_string(),
                    api_key_from_env: false,
                    api_key_encrypted: None,
                    credential_ref: None,
                    base_url: None,
                    model: Some("gpt-4o".to_string()),
                    fast_model: Some("gpt-4o-mini".to_string()),
                    vision_model: None,
                    reasoning_effort: None,
                    responses_only_models: vec![],
                    request_overrides: None,
                    extra: Default::default(),
                }),
                ..ProviderConfigs::default()
            },
        };

        let areas = resolve_global_area_models(&config, "openai", &test_registry());
        assert_eq!(
            areas.fast.as_ref().map(|m| m.model_name.as_str()),
            Some("gpt-4o-mini")
        );
    }

    // ---- reasoning effort cascade ----

    #[test]
    fn reasoning_prefers_session_then_request_then_model_then_provider() {
        assert_eq!(
            resolve_effective_reasoning_effort(
                Some(ReasoningEffort::Max),
                Some(ReasoningEffort::High),
                Some(ReasoningEffort::Low),
                Some(ReasoningEffort::Medium),
            ),
            (Some(ReasoningEffort::Max), ReasoningEffortSource::Session)
        );
        assert_eq!(
            resolve_effective_reasoning_effort(
                None,
                Some(ReasoningEffort::High),
                Some(ReasoningEffort::Low),
                Some(ReasoningEffort::Medium),
            ),
            (Some(ReasoningEffort::High), ReasoningEffortSource::Request)
        );
        assert_eq!(
            resolve_effective_reasoning_effort(
                None,
                None,
                Some(ReasoningEffort::Low),
                Some(ReasoningEffort::Medium),
            ),
            (
                Some(ReasoningEffort::Low),
                ReasoningEffortSource::ModelDefault
            )
        );
        assert_eq!(
            resolve_effective_reasoning_effort(None, None, None, Some(ReasoningEffort::Low),),
            (
                Some(ReasoningEffort::Low),
                ReasoningEffortSource::ProviderDefault
            )
        );
    }

    #[test]
    fn reasoning_none_when_nothing_configured() {
        let (effort, source) = resolve_effective_reasoning_effort(None, None, None, None);
        assert_eq!(effort, None);
        assert_eq!(source, ReasoningEffortSource::None);
    }

    #[test]
    fn canonical_default_is_medium_and_used_as_terminal() {
        // The one place "medium" is defined; callers needing a concrete value
        // use this rather than hardcoding a level.
        assert_eq!(DEFAULT_REASONING_EFFORT, ReasoningEffort::Medium);
        let (effort, _) = resolve_effective_reasoning_effort(None, None, None, None);
        assert_eq!(
            effort.unwrap_or(DEFAULT_REASONING_EFFORT),
            ReasoningEffort::Medium
        );
    }
}
