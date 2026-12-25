use bamboo_config::RequestOverridesConfig;
use bamboo_domain::ReasoningEffort;
use serde_json::Value;

use super::controls::patches_reasoning_control;
use super::path::{parse_path, PathSegment};
use super::scope::resolve_scope;
use super::tool_selection::{client_tools_only, validate_declared_tools};
use super::{
    ENDPOINT_CHAT_COMPLETIONS, ENDPOINT_MESSAGES, ENDPOINT_RESPONSES,
    ENDPOINT_STREAM_GENERATE_CONTENT,
};
use crate::provider::{
    current_completion_diagnostics, CompletionDiagnostics, LLMError, OutputLimitRecoveryControls,
    Result, OUTPUT_LIMIT_CONVERGENCE_HINT,
};

/// Inspect the final wire controls after masking and operator body patches.
/// Keep recovery bound to the observed protocol, effort and output cap.
pub(crate) fn mask_and_prepare_agent_request(
    body: &mut Value,
    masking: &crate::masking::ProviderMasking,
    overrides: Option<&RequestOverridesConfig>,
    endpoint: &'static str,
    model: &str,
) -> Result<()> {
    let Some(diagnostics) = current_completion_diagnostics().filter(|d| d.is_agent_round()) else {
        return masking.apply(body, endpoint, model);
    };
    if diagnostics.tools_disabled() {
        if let Some(body) = body.as_object_mut() {
            // A summary is text-only even when an operator selects a tool
            // for other generation requests on this provider.
            for field in [
                "tools",
                "tool_choice",
                "toolConfig",
                "tool_config",
                "parallel_tool_calls",
            ] {
                body.remove(field);
            }
        }
    }
    if diagnostics.is_task_split() {
        if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
            tools.retain(|tool| {
                tool.get("name")
                    .or_else(|| tool.pointer("/function/name"))
                    .and_then(Value::as_str)
                    != Some(bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME)
            });
        }
    }
    // Removed declarations must not contribute aliases or counters to this request.
    masking.apply(body, endpoint, model)?;
    let prompt_key = match endpoint {
        ENDPOINT_RESPONSES => "input",
        ENDPOINT_STREAM_GENERATE_CONTENT => "contents",
        _ => "messages",
    };
    diagnostics.observe_prompt_lines(&body[prompt_key]);
    validate_declared_tools(body, endpoint)?;
    let masking = &masking.config;
    let (effort_path, limit_path, low) = match endpoint {
        ENDPOINT_CHAT_COMPLETIONS => ("/reasoning_effort", "/max_completion_tokens", "low"),
        ENDPOINT_RESPONSES => ("/reasoning/effort", "/max_output_tokens", "low"),
        ENDPOINT_MESSAGES => ("/output_config/effort", "/max_tokens", "low"),
        ENDPOINT_STREAM_GENERATE_CONTENT => (
            "/generationConfig/thinkingConfig/thinkingLevel",
            "/generationConfig/maxOutputTokens",
            "LOW",
        ),
        _ => return Ok(()),
    };
    let limit = output_limit(body, &diagnostics, endpoint, model, limit_path)?;
    let effort = body
        .pointer(effort_path)
        .and_then(Value::as_str)
        .and_then(ReasoningEffort::parse)
        .filter(|effort| *effort != ReasoningEffort::Disabled);
    let native_control = match endpoint {
        ENDPOINT_MESSAGES => {
            body.pointer("/thinking/type").and_then(Value::as_str) == Some("adaptive")
        }
        ENDPOINT_CHAT_COMPLETIONS => {
            body.get("enable_thinking").is_none() && body.get("thinking").is_none()
        }
        ENDPOINT_STREAM_GENERATE_CONTENT => body
            .pointer("/generationConfig/thinkingConfig/thinkingBudget")
            .is_none(),
        _ => true,
    };
    let compatible_messages = endpoint == ENDPOINT_MESSAGES && diagnostics.is_compatible_messages();
    let client_only = client_tools_only(endpoint, body);
    let single_candidate = match endpoint {
        ENDPOINT_CHAT_COMPLETIONS => body.get("n"),
        ENDPOINT_STREAM_GENERATE_CONTENT => body.pointer("/generationConfig/candidateCount"),
        _ => None,
    }
    .is_none_or(|count| count.as_u64() == Some(1));
    let private_request = single_candidate
        && (client_only || client_search_only(endpoint, body))
        && [
            "web_search_options",
            "previous_response_id",
            "conversation",
            "cachedContent",
            "cached_content",
            "container",
            "mcp_servers",
            "mcpServers",
        ]
        .iter()
        .all(|key| body.get(key).is_none())
        && ["background", "store"]
            .iter()
            .all(|key| body.get(key).is_none_or(|v| v == false));
    let candidate =
        (client_only && single_candidate && !crate::retry::work_request_budget_active())
            .then_some(limit)
            .and_then(|output_limit| {
                let mut control_is_pinned = false;
                let mut prompt_or_model_patched = false;
                if let Some(config) = overrides {
                    let effort_segments = parse_path(effort_path);
                    for patch in resolve_scope(config, endpoint, Some(model)).body_patch {
                        let path = parse_path(&patch.path);
                        control_is_pinned |= patches_reasoning_control(endpoint, &path)
                            && !(effort == Some(ReasoningEffort::Low) && path == effort_segments);
                        prompt_or_model_patched |= path
                            .first()
                            .and_then(PathSegment::key)
                            .is_none_or(|key| key == prompt_key || key == "model");
                    }
                }
                // Altering effort and resuming unfinished work have separate
                // prerequisites. A custom gateway can keep reasoning even when the
                // operator removes, pins or replaces its reasoning controls.
                let lowerable_effort = effort.filter(|effort| {
                    native_control
                        && !control_is_pinned
                        && (*effort == ReasoningEffort::Low || masking.apply_masking(low) == low)
                });
                if !compatible_messages && lowerable_effort.is_none() {
                    return None;
                }
                let allows_convergence = !prompt_or_model_patched
                    && masking.apply_masking(OUTPUT_LIMIT_CONVERGENCE_HINT)
                        == OUTPUT_LIMIT_CONVERGENCE_HINT;
                Some(OutputLimitRecoveryControls {
                    endpoint,
                    lowerable_effort,
                    output_limit,
                    allows_convergence,
                    compatible_messages,
                })
            });
    if diagnostics.observe_agent_round_request(endpoint, limit, candidate, private_request)? {
        *body
            .pointer_mut(effort_path)
            .expect("validated wire effort field") = Value::String(low.into());
    }
    Ok(())
}

fn client_search_only(endpoint: &str, body: &Value) -> bool {
    endpoint == ENDPOINT_RESPONSES
        && body["tools"].as_array().is_some_and(|tools| {
            tools.iter().all(|tool| {
                tool["type"] == "function"
                    || (tool["type"] == "tool_search" && tool["execution"] == "client")
            })
        })
}

fn output_limit(
    body: &mut Value,
    diagnostics: &CompletionDiagnostics,
    endpoint: &str,
    model: &str,
    limit_path: &str,
) -> Result<Option<u64>> {
    let legacy_limit_path = (endpoint == ENDPOINT_CHAT_COMPLETIONS).then_some("/max_tokens");
    if let Some(window_limit) = diagnostics.model_window_limit() {
        // Gemini addresses the model in the URL. The other adapters must
        // still address the model whose capacity the runtime resolved.
        if endpoint != ENDPOINT_STREAM_GENERATE_CONTENT
            && body.get("model").and_then(Value::as_str) != Some(model)
        {
            return Err(LLMError::RequestFailed(
                "Set the routed model in provider settings when using model windows".into(),
            ));
        }
        let limit_paths = std::iter::once(limit_path).chain(legacy_limit_path);
        let mut wire_limit = u64::from(window_limit);
        let mut has_output_control = false;
        for field in limit_paths.clone().filter_map(|path| body.pointer(path)) {
            let configured = field.as_u64().filter(|limit| *limit > 0).ok_or_else(|| {
                LLMError::RequestFailed("Model output limit must be a positive integer".into())
            })?;
            wire_limit = wire_limit.min(configured);
            has_output_control = true;
        }
        if !has_output_control
            && (endpoint == ENDPOINT_MESSAGES || !diagnostics.allows_provider_default_output())
        {
            return Err(LLMError::RequestFailed(
                "Model window requires an output limit on the final request".into(),
            ));
        }
        for path in limit_paths {
            if let Some(field) = body.pointer_mut(path) {
                *field = Value::from(wire_limit);
            }
        }
    }
    let limit = body
        .pointer(limit_path)
        .or_else(|| legacy_limit_path.and_then(|path| body.pointer(path)))
        .and_then(Value::as_u64)
        .filter(|limit| *limit > 0);
    Ok(limit)
}
