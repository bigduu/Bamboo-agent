//! Select and validate the target once, before admitting a prompt. Preserve
//! the legacy bare model only when it was supplied on the command line.
use super::Session;
use bamboo_config::Config;
use bamboo_domain::ProviderModelRef;
use bamboo_engine::model_config_helper::{
    get_default_model_for_provider, resolve_provider_routing_key, try_resolve_exact_model,
};
use bamboo_engine::session_app::provider_model::session_effective_model_ref;
use bamboo_llm::ProviderRegistry;
use std::sync::Arc;

#[derive(Default, Clone, PartialEq, Eq, Debug)]
pub(super) struct ModelSelection {
    /// A provider-only flag before admission, then the canonical routing key.
    pub(super) provider: Option<String>,
    pub(super) model: Option<String>,
    pub(super) model_ref: Option<ProviderModelRef>,
}

impl ModelSelection {
    pub(super) fn resolve(
        config: &Config,
        registry: &Arc<ProviderRegistry>,
        model: &Option<String>,
        provider: &Option<String>,
    ) -> Result<Self, String> {
        let mut selection =
            resolve_model_selection(model, provider, config.effective_default_provider())?;
        selection.admit(config, registry, None)?;
        Ok(selection)
    }

    /// A resumed session can supply a target only in the absence of an explicit
    /// override. Preserve the saved account even if the default has changed.
    pub(super) fn inherit(
        &mut self,
        config: &Config,
        registry: &Arc<ProviderRegistry>,
        session: &Session,
    ) -> Result<(), String> {
        if self.model_ref.is_some() {
            return Ok(());
        }
        self.admit(config, registry, Some(session))
    }

    fn admit(
        &mut self,
        config: &Config,
        registry: &Arc<ProviderRegistry>,
        saved: Option<&Session>,
    ) -> Result<(), String> {
        let origin = if saved.is_some() {
            "headless inherited"
        } else {
            "headless"
        };
        let route = |provider: &str| {
            resolve_provider_routing_key(config, provider, registry)
                .map_err(|error| format!("resolve {origin} provider: {error}"))
        };
        let target = match saved {
            Some(session) => session
                .model_ref
                .clone()
                .or_else(|| session_effective_model_ref(session)),
            None => self.model_ref.take(),
        };
        let mut target = match target {
            Some(target) => target,
            None => {
                let hint = match saved {
                    Some(session) => session.provider_name(),
                    None => self.provider.take(),
                };
                let Some(hint) = hint else {
                    return Ok(());
                };
                let provider = route(&hint)?;
                let model = get_default_model_for_provider(config, &provider)
                    .map_err(|error| format!("resolve {origin} model: {error}"))?;
                ProviderModelRef::new(provider, model)
            }
        };
        if saved.is_some() {
            let model = target.model.trim();
            if target.provider.trim().is_empty() || model.is_empty() || model == "unknown" {
                return Err("invalid headless inherited provider/model reference".to_string());
            }
            target.model = model.to_owned();
        }
        target.provider = route(&target.provider)?;
        try_resolve_exact_model(config, registry, &target)
            .map_err(|error| format!("admit {origin} model: {error}"))?;

        // Both the initial request and every response use this resolved pair.
        self.provider = Some(target.provider.clone());
        self.model_ref = Some(target);
        Ok(())
    }
}

/// Reconcile `-m`/`--provider` into a [`ModelSelection`].
///
/// One model grammar for the whole `bamboo` binary — the same
/// bare-model-on-default-provider rule `actor run` already uses:
/// - `-m provider:model`         → ref(provider, model)
/// - `--provider P` + `-m model` → ref(P, model)
/// - `-m model` (bare)           → ref(default_provider, model)
/// - `--provider P` (no `-m`)    → provider = P; `run` then resolves P's
///                                 configured default model and pins that ref
/// - neither                     → all defaults flow from the session/config
///
/// A `provider:model` spec whose provider conflicts with `--provider` is an error.
pub(super) fn resolve_model_selection(
    model: &Option<String>,
    provider: &Option<String>,
    default_provider: &str,
) -> Result<ModelSelection, String> {
    let cli_provider = provider.as_deref().map(str::trim).filter(|p| !p.is_empty());

    // Split an explicit `provider:model` spec, if any — shared grammar (#246).
    let (spec_provider, bare_model) = match model.as_deref() {
        Some(raw) => {
            match crate::model_spec::parse_model_spec(raw).map_err(|e| format!("-m {e}"))? {
                Some(parsed) => (parsed.provider, Some(parsed.model)),
                None => (None, None),
            }
        }
        None => (None, None),
    };

    // Reconcile the provider named inside `-m provider:model` against `--provider`.
    let chosen_provider = match (spec_provider, cli_provider) {
        (Some(a), Some(b)) if !a.eq_ignore_ascii_case(b) => {
            return Err(format!(
                "conflicting providers: -m specifies '{a}', --provider is '{b}' (drop one)"
            ));
        }
        (Some(a), _) => Some(a),
        (None, Some(b)) => Some(b.to_string()),
        (None, None) => None,
    };

    Ok(match (chosen_provider, bare_model) {
        // A model id is present → resolve a concrete provider+model ref (new
        // path) AND carry the bare model as the legacy-path fallback. A bare
        // model with no provider binds to the configured default provider.
        (provider, Some(model)) => {
            let provider = provider.unwrap_or_else(|| default_provider.trim().to_string());
            if provider.is_empty() {
                return Err(format!(
                    "-m '{model}': no provider given and no default provider is configured \
                     (use `provider:model`, add `--provider`, or run `bamboo init`)"
                ));
            }
            ModelSelection {
                provider: None,
                model: Some(model.clone()),
                model_ref: Some(ProviderModelRef::new(provider, model)),
            }
        }
        // Provider only → the handler picks that provider's default model.
        (Some(provider), None) => ModelSelection {
            provider: Some(provider),
            model: None,
            model_ref: None,
        },
        // Nothing specified → session/config defaults flow unchanged.
        (None, None) => ModelSelection::default(),
    })
}
