use bamboo_config::RequestOverridesConfig;

use super::path::{parse_path, PathSegment};
use super::scope::resolve_scope;
use super::{
    ENDPOINT_CHAT_COMPLETIONS, ENDPOINT_MESSAGES, ENDPOINT_RESPONSES,
    ENDPOINT_STREAM_GENERATE_CONTENT,
};

pub(super) fn patches_reasoning_control(endpoint: &str, path: &[PathSegment]) -> bool {
    if path.is_empty() {
        return true;
    }
    let key = |index: usize| path.get(index).and_then(PathSegment::key);
    match (endpoint, key(0)) {
        (ENDPOINT_MESSAGES, Some("thinking")) => key(1) != Some("budget_tokens"),
        (ENDPOINT_MESSAGES, Some("output_config")) => key(1).is_none_or(|key| key == "effort"),
        (
            ENDPOINT_CHAT_COMPLETIONS,
            Some("reasoning_effort" | "reasoning" | "thinking" | "enable_thinking" | "extra_body"),
        ) => true,
        (ENDPOINT_RESPONSES, Some("reasoning")) => key(1).is_none_or(|key| key == "effort"),
        (ENDPOINT_STREAM_GENERATE_CONTENT, Some("generationConfig")) => {
            key(1).is_none_or(|key| key == "thinkingConfig")
        }
        _ => false,
    }
}

fn overrides_paths(
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &str,
    model: &str,
    matches_path: impl Fn(&[PathSegment]) -> bool,
) -> bool {
    overrides.is_some_and(|config| {
        resolve_scope(config, endpoint, Some(model))
            .body_patch
            .iter()
            .any(|patch| matches_path(&parse_path(&patch.path)))
    })
}

pub(crate) fn messages_controls_overridden(
    overrides: Option<&RequestOverridesConfig>,
    model: &str,
) -> bool {
    overrides_paths(overrides, ENDPOINT_MESSAGES, model, |path| {
        patches_reasoning_control(ENDPOINT_MESSAGES, path)
            || matches!(
                path.first().and_then(PathSegment::key),
                Some("model" | "tool_choice")
            )
    })
}

#[cfg(feature = "litellm-wire-types")]
pub(crate) fn messages_reasoning_overridden(
    overrides: Option<&RequestOverridesConfig>,
    model: &str,
) -> bool {
    overrides_paths(overrides, ENDPOINT_MESSAGES, model, |path| {
        patches_reasoning_control(ENDPOINT_MESSAGES, path)
            || matches!(
                path.first().and_then(PathSegment::key),
                Some("model" | "thinking" | "thinking_budget")
            )
    })
}

#[cfg(feature = "litellm-wire-types")]
pub(crate) fn gemini_contents_overridden(
    overrides: Option<&RequestOverridesConfig>,
    model: &str,
) -> bool {
    overrides_paths(overrides, ENDPOINT_STREAM_GENERATE_CONTENT, model, |path| {
        path.is_empty() || path.first().and_then(PathSegment::key) == Some("contents")
    })
}

#[cfg(feature = "litellm-wire-types")]
pub(crate) fn gemini_reasoning_overridden(
    overrides: Option<&RequestOverridesConfig>,
    model: &str,
) -> bool {
    overrides_paths(overrides, ENDPOINT_STREAM_GENERATE_CONTENT, model, |path| {
        patches_reasoning_control(ENDPOINT_STREAM_GENERATE_CONTENT, path)
    })
}

pub(crate) fn chat_completions_controls_overridden(
    overrides: Option<&RequestOverridesConfig>,
    model: &str,
) -> bool {
    overrides_paths(overrides, ENDPOINT_CHAT_COMPLETIONS, model, |path| {
        patches_reasoning_control(ENDPOINT_CHAT_COMPLETIONS, path)
            || matches!(
                path.first().and_then(PathSegment::key),
                Some("model" | "max_tokens" | "max_completion_tokens")
            )
    })
}

/// A configured Work budget cannot accept arbitrary wire body patches (which
/// may replace/remove token limits, model, prompts or candidate counts). Reject
/// the resolved patch before any model request; header-only overrides remain.
pub(crate) fn validate_budgeted_overrides(
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &str,
    model: Option<&str>,
) -> crate::provider::Result<()> {
    if crate::retry::work_request_budget_active()
        && overrides
            .is_some_and(|config| !resolve_scope(config, endpoint, model).body_patch.is_empty())
    {
        return Err(crate::provider::LLMError::RequestFailed(
            "Configured Work token accounting does not permit request body patches".into(),
        ));
    }
    Ok(())
}
