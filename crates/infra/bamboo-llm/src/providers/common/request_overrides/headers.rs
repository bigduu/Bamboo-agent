use std::collections::HashMap;

use bamboo_config::{RequestOverridesConfig, TemplateExpr, TemplateExprSpec};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use sha2::{Digest, Sha256};

use super::super::log_identity;
use super::scope::resolve_scope;
use super::templates::{render_format_template, resolve_template_expr};
use super::ENDPOINT_MODELS;
use crate::provider::ProviderModelInfo;

const SESSION_AFFINITY_PLACEHOLDER: &str = "{session_affinity}";

const FORBIDDEN_HEADER_NAMES: [&str; 4] =
    ["host", "content-length", "transfer-encoding", "connection"];

pub fn apply_overrides_to_header_map(
    headers: &mut HeaderMap,
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &str,
    model: Option<&str>,
) {
    apply_overrides_to_session_headers(headers, overrides, endpoint, model, None);
}

pub fn apply_overrides_to_header_map_with_env(
    headers: &mut HeaderMap,
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &str,
    model: Option<&str>,
    env_vars: &HashMap<String, String>,
) {
    apply_header_overrides(headers, overrides, endpoint, model, None, env_vars);
}

pub(crate) fn apply_overrides_to_session_headers(
    headers: &mut HeaderMap,
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &str,
    model: Option<&str>,
    session_id: Option<&str>,
) {
    let env_vars = bamboo_config::Config::current_env_vars();
    apply_header_overrides(headers, overrides, endpoint, model, session_id, &env_vars);
}

pub(super) fn apply_header_overrides(
    headers: &mut HeaderMap,
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &str,
    model: Option<&str>,
    session_id: Option<&str>,
    env_vars: &HashMap<String, String>,
) {
    let Some(overrides) = overrides else {
        return;
    };

    let resolved = resolve_scope(overrides, endpoint, model);
    for (name, expr) in resolved.headers {
        let header_name = name.as_str();
        if header_name.is_empty() {
            continue;
        }
        if FORBIDDEN_HEADER_NAMES.contains(&header_name) {
            tracing::warn!(target: super::LOG_TARGET,
                "Skipping forbidden request override header_hash={} for endpoint '{}'",
                log_identity(header_name),
                endpoint
            );
            continue;
        }

        let value = if let Some(template) = session_affinity_template(&expr) {
            let Some(session_id) = session_id.filter(|id| !id.trim().is_empty()) else {
                continue;
            };
            let key = session_affinity(session_id);
            Some(render_format_template(
                &template.replace(SESSION_AFFINITY_PLACEHOLDER, &key),
                env_vars,
            ))
        } else {
            resolve_template_expr(&expr, env_vars)
        };
        let Some(value) = value else {
            tracing::warn!(target: super::LOG_TARGET,
                "Skipping request override header_hash={} because its value did not resolve",
                log_identity(header_name)
            );
            continue;
        };

        let parsed_name = match HeaderName::from_bytes(header_name.as_bytes()) {
            Ok(name) => name,
            Err(_) => {
                tracing::warn!(target: super::LOG_TARGET,
                    "Skipping invalid request override header_name_hash={}",
                    log_identity(header_name)
                );
                continue;
            }
        };
        let parsed_value = match HeaderValue::from_str(&value) {
            Ok(value) => value,
            Err(_) => {
                tracing::warn!(target: super::LOG_TARGET,
                    "Skipping request override header_hash={} due to invalid value",
                    log_identity(header_name)
                );
                continue;
            }
        };

        headers.insert(parsed_name, parsed_value);
    }
}

pub(crate) fn session_affinity(session_id: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"bamboo.provider-header.session-affinity.v1\0");
    digest.update(session_id.as_bytes());
    hex::encode(digest.finalize())
}

fn session_affinity_template(expr: &TemplateExpr) -> Option<&str> {
    match expr {
        TemplateExpr::Structured(TemplateExprSpec::Format { template })
            if template.contains(SESSION_AFFINITY_PLACEHOLDER) =>
        {
            Some(template)
        }
        _ => None,
    }
}

/// Gateways can route the same model ID differently under request-specific
/// headers. Keep catalog IDs but withhold capacities when these scopes differ.
pub(crate) fn bind_catalog_limits(
    mut models: Vec<ProviderModelInfo>,
    overrides: Option<&RequestOverridesConfig>,
    generation_endpoints: impl Fn(&str) -> &'static [&'static str],
) -> Vec<ProviderModelInfo> {
    let Some(overrides) = overrides.filter(|overrides| {
        overrides
            .common
            .headers
            .values()
            .any(|expr| session_affinity_template(expr).is_some())
            || overrides
                .endpoints
                .values()
                .any(|scope| !scope.headers.is_empty())
            || overrides
                .rules
                .iter()
                .any(|rule| !rule.scope.headers.is_empty())
    }) else {
        return models;
    };
    let mut catalog_headers = resolve_scope(overrides, ENDPOINT_MODELS, None).headers;
    catalog_headers.retain(|_, expr| session_affinity_template(expr).is_none());
    for model in &mut models {
        if generation_endpoints(&model.id).iter().any(|endpoint| {
            resolve_scope(overrides, endpoint, Some(&model.id)).headers != catalog_headers
        }) {
            *model = ProviderModelInfo::from_id(std::mem::take(&mut model.id));
        }
    }
    models
}
