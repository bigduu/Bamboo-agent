use std::collections::HashMap;

use bamboo_config::{PatchValue, TemplateExpr, TemplateExprSpec};
use chrono::Utc;
use serde_json::Value;
use uuid::Uuid;

pub(super) fn resolve_patch_value(
    value: &PatchValue,
    env_vars: &HashMap<String, String>,
) -> Option<Value> {
    match value {
        PatchValue::Json(value) => Some(value.clone()),
        PatchValue::Template(expr) => resolve_template_expr(expr, env_vars).map(Value::String),
    }
}

pub(super) fn resolve_template_expr(
    expr: &TemplateExpr,
    env_vars: &HashMap<String, String>,
) -> Option<String> {
    match expr {
        TemplateExpr::Literal(value) => Some(value.clone()),
        TemplateExpr::Structured(spec) => match spec {
            TemplateExprSpec::Literal { value } => Some(value.clone()),
            TemplateExprSpec::EnvRef { name, fallback } => {
                let key = name.trim();
                if key.is_empty() {
                    return fallback.clone();
                }
                env_vars.get(key).cloned().or_else(|| fallback.clone())
            }
            TemplateExprSpec::Generated { generator } => Some(match generator {
                bamboo_config::GeneratedValue::Uuid => Uuid::new_v4().to_string(),
                bamboo_config::GeneratedValue::UnixMs => Utc::now().timestamp_millis().to_string(),
            }),
            TemplateExprSpec::Format { template } => {
                Some(render_format_template(template, env_vars))
            }
        },
    }
}

pub(super) fn render_format_template(
    mut template: &str,
    env_vars: &HashMap<String, String>,
) -> String {
    let mut output = String::with_capacity(template.len());
    while let Some((prefix, tail)) = template.split_once('{') {
        let Some((token, rest)) = tail.split_once('}') else {
            break;
        };
        output.push_str(prefix);
        if let Some(resolved) = resolve_format_token(token.trim(), env_vars) {
            output.push_str(&resolved);
        } else {
            output.push('{');
            output.push_str(token);
            output.push('}');
        }
        template = rest;
    }
    output.push_str(template);
    output
}

fn resolve_format_token(token: &str, env_vars: &HashMap<String, String>) -> Option<String> {
    if token.eq_ignore_ascii_case("uuid") {
        return Some(Uuid::new_v4().to_string());
    }
    if token.eq_ignore_ascii_case("unix_ms") {
        return Some(Utc::now().timestamp_millis().to_string());
    }
    if let Some(key) = token.strip_prefix("env:") {
        return Some(env_vars.get(key.trim()).cloned().unwrap_or_default());
    }
    None
}
