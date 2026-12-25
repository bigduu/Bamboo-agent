use crate::providers::common::match_model_pattern;
use bamboo_config::{RequestOverridesConfig, RequestScopeOverride};

pub(super) fn resolve_scope(
    overrides: &RequestOverridesConfig,
    endpoint: &str,
    model: Option<&str>,
) -> RequestScopeOverride {
    let mut resolved = RequestScopeOverride::default();
    merge_scope(&mut resolved, &overrides.common);

    if let Some((_, endpoint_scope)) = overrides
        .endpoints
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(endpoint))
    {
        merge_scope(&mut resolved, endpoint_scope);
    }

    if let Some(model) = model {
        let mut matched_rules: Vec<_> = overrides
            .rules
            .iter()
            .filter(|rule| {
                rule.endpoint
                    .as_deref()
                    .is_none_or(|name| name.eq_ignore_ascii_case(endpoint))
            })
            .filter_map(|rule| {
                match_model_pattern(&rule.model_pattern, model).map(|key| (key, &rule.scope))
            })
            .collect();
        matched_rules.sort_by_key(|(key, _)| *key);
        for (_, scope) in matched_rules {
            merge_scope(&mut resolved, scope);
        }
    }
    resolved
}

fn merge_scope(dst: &mut RequestScopeOverride, src: &RequestScopeOverride) {
    for (key, value) in &src.headers {
        dst.headers
            .insert(key.trim().to_ascii_lowercase(), value.clone());
    }
    dst.body_patch.extend_from_slice(&src.body_patch);
}
