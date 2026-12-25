use std::collections::HashMap;

use bamboo_config::{BodyPatch, BodyPatchOp, RequestOverridesConfig};
use serde_json::Value;

use super::super::log_identity;
use super::path::{parse_path, remove_value_at_path, set_value_at_path, PathSegment};
use super::scope::resolve_scope;
use super::templates::resolve_patch_value;
use super::ENDPOINT_MESSAGES;

pub fn apply_overrides_to_body(
    body: &mut Value,
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &str,
    model: Option<&str>,
) {
    let env_vars = bamboo_config::Config::current_env_vars();
    apply_overrides_to_body_with_env(body, overrides, endpoint, model, &env_vars);
}

pub fn apply_overrides_to_body_with_env(
    body: &mut Value,
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &str,
    model: Option<&str>,
    env_vars: &HashMap<String, String>,
) {
    let Some(overrides) = overrides else {
        return;
    };

    let resolved = resolve_scope(overrides, endpoint, model);
    apply_body_patches(body, &resolved.body_patch, env_vars);
}

pub(super) fn apply_body_patches(
    body: &mut Value,
    patches: &[BodyPatch],
    env_vars: &HashMap<String, String>,
) {
    for patch in patches {
        let path = parse_path(&patch.path);
        match patch.op {
            BodyPatchOp::Set => {
                let Some(raw) = patch.value.as_ref() else {
                    tracing::warn!(target: super::LOG_TARGET,
                        "Skipping body_patch set op without value for path_hash={}",
                        log_identity(&patch.path)
                    );
                    continue;
                };
                let Some(value) = resolve_patch_value(raw, env_vars) else {
                    tracing::warn!(target: super::LOG_TARGET,
                        "Skipping body_patch set op for path_hash={} because value did not resolve",
                        log_identity(&patch.path)
                    );
                    continue;
                };
                set_value_at_path(body, &path, value);
            }
            BodyPatchOp::Remove => {
                remove_value_at_path(body, &path);
            }
        }
    }
}

/// Read an explicit numeric Messages cap before encoding the required field.
pub(crate) fn configured_messages_output_limit(
    overrides: Option<&RequestOverridesConfig>,
    model: &str,
) -> Option<u32> {
    let scope = resolve_scope(overrides?, ENDPOINT_MESSAGES, Some(model));
    let env_vars = bamboo_config::Config::current_env_vars();
    let mut value = None;
    for patch in scope.body_patch {
        if !matches!(parse_path(&patch.path).as_slice(), [PathSegment::Key(key)] if key == "max_tokens")
        {
            continue;
        }
        match patch.op {
            BodyPatchOp::Remove => value = None,
            BodyPatchOp::Set => {
                if let Some(resolved) = patch
                    .value
                    .as_ref()
                    .and_then(|raw| resolve_patch_value(raw, &env_vars))
                {
                    value = resolved.as_u64().and_then(|raw| u32::try_from(raw).ok());
                }
            }
        }
    }
    value
}
