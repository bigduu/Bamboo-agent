use bamboo_config::{ModelRequestRule, RequestOverridesConfig, RequestScopeOverride};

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
        let normalized = model.trim().to_ascii_lowercase();
        let mut matched_rules: Vec<_> = overrides
            .rules
            .iter()
            .filter_map(|rule| {
                match_rule_specificity(rule, endpoint, &normalized).map(|key| (key, &rule.scope))
            })
            .collect();
        // Stable sorting keeps configuration order for equally specific rules.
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

fn match_rule_specificity(
    rule: &ModelRequestRule,
    endpoint: &str,
    model: &str,
) -> Option<(u8, usize)> {
    if let Some(rule_endpoint) = rule.endpoint.as_deref() {
        if !rule_endpoint.eq_ignore_ascii_case(endpoint) {
            return None;
        }
    }

    let pattern = rule.model_pattern.trim().to_ascii_lowercase();
    if pattern.is_empty() {
        return None;
    }

    if let Some(prefix) = pattern.strip_suffix('*') {
        if model.starts_with(prefix) {
            return Some((0, prefix.len()));
        }
        return None;
    }

    if model == pattern {
        return Some((1, pattern.len()));
    }

    None
}
