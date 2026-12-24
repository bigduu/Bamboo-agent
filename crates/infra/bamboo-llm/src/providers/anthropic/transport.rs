#[cfg(feature = "litellm-wire-types")]
use super::litellm;
use super::{
    apply_cache_ttl_header, apply_required_tool_choice, is_official_anthropic_base_url,
    stream_retry, AnthropicProvider, AnthropicStreamState, MessagesPrompt,
};
use crate::provider::{required_tool_from_options, LLMError, LLMRequestOptions, LLMStream, Result};
use crate::providers::common::{log_identity, request_overrides};
use bamboo_domain::{ReasoningEffort, DEFAULT_REASONING_EFFORT};
use serde_json::{json, Value};

pub(super) fn remove_legacy_thinking_budget(
    body: &mut Value,
    selected_effort: Option<ReasoningEffort>,
) {
    let Some(fields) = body.as_object_mut() else {
        return;
    };
    let had_legacy_budget = fields.remove("thinking_budget").is_some();
    let had_nested_budget = fields
        .get_mut("thinking")
        .and_then(Value::as_object_mut)
        .and_then(|thinking| thinking.remove("budget_tokens"))
        .is_some();
    if !had_legacy_budget && !had_nested_budget {
        return;
    }

    let thinking_mode = fields
        .get("thinking")
        .and_then(|thinking| thinking.get("type"))
        .and_then(Value::as_str);
    let replace_legacy_mode =
        thinking_mode == Some("enabled") || (had_nested_budget && thinking_mode.is_none());
    let wire_effort = fields
        .get("output_config")
        .and_then(|output| output.get("effort"))
        .and_then(Value::as_str);
    let replacement_mode = match wire_effort.or(selected_effort.map(ReasoningEffort::as_str)) {
        Some("none") => Some("disabled"),
        Some(_) => Some("adaptive"),
        None => None,
    };

    // An old override may have removed the modern effort together with
    // installing the numeric budget. Restore the selected tier in that case.
    if wire_effort.is_none() && thinking_mode != Some("disabled") {
        if let Some(effort) = selected_effort.filter(|effort| *effort != ReasoningEffort::Disabled)
        {
            let output = fields.entry("output_config").or_insert_with(|| json!({}));
            if !output.is_object() {
                *output = json!({});
            }
            output["effort"] = json!(effort.as_str());
        }
    }

    if replace_legacy_mode {
        if let Some(mode) = replacement_mode {
            body["thinking"]["type"] = json!(mode);
        } else {
            fields.remove("thinking");
        }
    }
}

fn is_deepseek_v4_model(model: &str) -> bool {
    let model = model
        .trim()
        .rsplit('/')
        .next()
        .unwrap_or(model)
        .to_ascii_lowercase();
    let model_id = model
        .rsplit_once(".deepseek-")
        .map_or(model.as_str(), |(namespace, _)| {
            &model[namespace.len() + 1..]
        });
    [
        "deepseek-flash",
        "deepseek-v4",
        "deepseek-v4-flash",
        "deepseek-v4-pro",
        "deepseek-v4.1-flash",
    ]
    .iter()
    .any(|known| {
        model_id.strip_prefix(known).is_some_and(|suffix| {
            suffix.is_empty()
                || suffix.strip_prefix('-').is_some_and(|revision| {
                    matches!(revision.len(), 4 | 8) && revision.bytes().all(|b| b.is_ascii_digit())
                })
        })
    })
}

impl AnthropicProvider {
    pub(super) async fn stream_messages(
        &self,
        mut prompt: MessagesPrompt<'_>,
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        crate::image_budget::validate_tool_image_budget(prompt.messages).map_err(LLMError::Api)?;
        request_overrides::validate_budgeted_overrides(
            self.core.request_overrides.as_ref(),
            request_overrides::ENDPOINT_MESSAGES,
            Some(model),
        )?;
        let explicit = max_output_tokens
            .into_iter()
            .chain(self.max_tokens)
            .min()
            .or_else(|| {
                request_overrides::configured_messages_output_limit(
                    self.core.request_overrides.as_ref(),
                    model,
                )
            });
        let max_tokens =
            crate::provider::required_messages_output_limit(self, model, explicit).await?;
        let parallel_tool_calls = options.and_then(|o| o.parallel_tool_calls);
        let required_tool = required_tool_from_options(options, prompt.tools)?;
        let request_reasoning_effort = options.and_then(|o| o.reasoning_effort);
        let compatible_gateway = !is_official_anthropic_base_url(&self.core.base_url);
        let completion_diagnostics = crate::provider::current_completion_diagnostics();
        let cache_plan = options.and_then(|o| o.cache.as_ref());
        let (reasoning_effort, reasoning_source) = if let Some(effort) = request_reasoning_effort {
            (Some(effort), "request")
        } else if options.and_then(|o| o.request_purpose.as_deref()) == Some("compression") {
            (
                self.core.reasoning_effort("anthropic", model, options),
                "summary_default",
            )
        } else if let Some(effort) = self.core.default_reasoning_effort {
            (Some(effort), "provider_default")
        } else if compatible_gateway
            && is_deepseek_v4_model(model)
            && completion_diagnostics
                .as_ref()
                .is_some_and(|d| d.is_agent_round())
            && required_tool.is_none()
            && !crate::retry::work_request_budget_active()
            && !request_overrides::messages_controls_overridden(
                self.core.request_overrides.as_ref(),
                model,
            )
            && self.core.masking_config.config.apply_masking("adaptive") == "adaptive"
            && self
                .core
                .masking_config
                .config
                .apply_masking(DEFAULT_REASONING_EFFORT.as_str())
                == DEFAULT_REASONING_EFFORT.as_str()
        {
            (Some(DEFAULT_REASONING_EFFORT), "agent_default")
        } else {
            (None, "none")
        };

        let request_purpose = options
            .and_then(|o| o.request_purpose.as_deref())
            .unwrap_or("unknown");
        let session_id = options.and_then(|options| options.session_id.as_deref());
        let session_log_id = session_id.unwrap_or("unknown-session");

        tracing::debug!(target: super::LOG_TARGET,
            "Anthropic provider using model_hash={}",
            log_identity(model)
        );

        // Operator-supplied reasoning/model controls use the established body
        // patch path so they can take precedence over configured effort.
        #[cfg(feature = "litellm-wire-types")]
        let use_litellm_controls = self.litellm_messages
            && !request_overrides::messages_reasoning_overridden(
                self.core.request_overrides.as_ref(),
                model,
            );
        prompt.parallel_tool_calls = parallel_tool_calls;
        prompt.cache = cache_plan;
        prompt.thinking_replay_always = self.thinking_replay_always;
        prompt.compatible_gateway = compatible_gateway;
        let mut body = prompt.streaming_body(
            model,
            max_tokens,
            reasoning_effort,
            #[cfg(feature = "litellm-wire-types")]
            use_litellm_controls,
        )?;
        #[cfg(feature = "litellm-wire-types")]
        let prepared_budget = if use_litellm_controls {
            body.pointer("/thinking/budget_tokens")
                .and_then(Value::as_u64)
        } else {
            None
        };
        request_overrides::apply_overrides_to_body(
            &mut body,
            self.core.request_overrides.as_ref(),
            request_overrides::ENDPOINT_MESSAGES,
            Some(model),
        );
        let Some(patched_max_tokens) = body["max_tokens"]
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
        else {
            return Err(LLMError::RequestFailed(
                "Messages max_tokens must be a non-negative integer".into(),
            ));
        };
        // Agent rounds check the patched request below. Auxiliary requests can
        // also carry a window allowance, for example during summarization.
        if let Some(room) = completion_diagnostics
            .as_ref()
            .filter(|diagnostics| !diagnostics.is_agent_round())
            .and_then(|diagnostics| diagnostics.model_window_limit())
        {
            body["max_tokens"] = Value::from(patched_max_tokens.min(room));
        }
        #[cfg(feature = "litellm-wire-types")]
        let retained_budget = litellm::retained_thinking_budget(&body, model, prepared_budget);
        #[cfg(not(feature = "litellm-wire-types"))]
        let retained_budget: Option<u64> = None;
        if retained_budget.is_none() {
            remove_legacy_thinking_budget(&mut body, reasoning_effort);
        }
        apply_required_tool_choice(&mut body, required_tool);
        // A compatible gateway can enforce reasoning without advertising it
        // on the request. This identifies the wire controls for recovery.
        if let Some(diagnostics) = completion_diagnostics
            .as_ref()
            .filter(|_| compatible_gateway)
        {
            diagnostics.mark_compatible_messages();
        }
        // Last-moment scan: mask every text value in the fully-assembled body.
        request_overrides::mask_and_prepare_agent_request(
            &mut body,
            &self.core.masking_config,
            self.core.request_overrides.as_ref(),
            request_overrides::ENDPOINT_MESSAGES,
            model,
        )?;
        #[cfg(feature = "litellm-wire-types")]
        if let Some(budget) = retained_budget {
            // Agent request preparation can lower the wire output ceiling.
            litellm::clamp_thinking_budget(&mut body, budget)?;
        }
        #[cfg(feature = "litellm-wire-types")]
        if self.litellm_messages {
            litellm::normalize_claude_tool_ids(&mut body, !compatible_gateway);
        }
        // DIAGNOSTIC: count image blocks actually present in the OUTGOING request
        // body (top-level content blocks AND inside tool_result content arrays), so
        // we can tell with certainty whether a screenshot reaches the wire vs being
        // dropped before send. image_blocks_on_wire=0 with a screenshot in the
        // conversation means the image never left bamboo.
        let (image_blocks_on_wire, cache_message_breakpoints) = body
            .get("messages")
            .and_then(|m| m.as_array())
            .map(|msgs| {
                msgs.iter()
                    .filter_map(|m| m.get("content").and_then(|c| c.as_array()))
                    .flatten()
                    .fold((0, 0), |(images, breakpoints), block| {
                        let mut n = usize::from(
                            block.get("type").and_then(|t| t.as_str()) == Some("image"),
                        );
                        if let Some(inner) = block.get("content").and_then(|c| c.as_array()) {
                            n += inner
                                .iter()
                                .filter(|b| b.get("type").and_then(|t| t.as_str()) == Some("image"))
                                .count();
                        }
                        (
                            images + n,
                            breakpoints + usize::from(block.get("cache_control").is_some()),
                        )
                    })
            })
            .unwrap_or_default();
        tracing::info!(target: super::LOG_TARGET,
            "[session_hash={}] Anthropic request image_blocks_on_wire={} cache_message_breakpoints={} model_hash={}",
            log_identity(session_log_id),
            image_blocks_on_wire,
            cache_message_breakpoints,
            log_identity(model)
        );
        let applied_reasoning_effort = reasoning_effort;
        let thinking_enabled = body
            .pointer("/thinking/type")
            .and_then(Value::as_str)
            .is_some_and(|mode| mode != "disabled");
        tracing::info!(target: super::LOG_TARGET,
            wire_max_tokens = body.get("max_tokens").and_then(serde_json::Value::as_u64),
            "[session_hash={}] Anthropic request model_hash={} reasoning_effort={} reasoning_source={} request_reasoning_enabled={} thinking_enabled={} planned_max_tokens={} purpose_hash={}",
            log_identity(session_log_id),
            log_identity(model),
            applied_reasoning_effort
                .map(ReasoningEffort::as_str)
                .unwrap_or("none"),
            reasoning_source,
            applied_reasoning_effort.is_some(),
            thinking_enabled,
            max_tokens,
            log_identity(request_purpose)
        );
        let mut headers = self.build_headers(
            request_overrides::ENDPOINT_MESSAGES,
            Some(model),
            session_id,
        )?;
        apply_cache_ttl_header(&mut headers, cache_plan);

        // Retry the *initial* request establishment on transient failures
        // (429/5xx, connect/timeout). The closure rebuilds a fresh request each
        // attempt; the returned response body is unread, so streaming below is
        // unaffected (issue #18).
        // One request keeps one policy snapshot across its budget and its send,
        // so a concurrent settings change cannot split them.
        let retry_config = crate::retry::global();
        let request_budget = crate::retry::InitialRequestBudget::new(&retry_config)
            .with_session_id(options.and_then(|o| o.session_id.as_deref()));
        let messages_url = format!("{}/messages", self.core.base_url);
        let client = self.core.client.clone();
        stream_retry::open(
            retry_config,
            request_budget,
            move || {
                client
                    .post(&messages_url)
                    .headers(headers.clone())
                    .json(&body)
            },
            move || AnthropicStreamState {
                requested_reasoning_effort: applied_reasoning_effort,
                request_thinking_enabled: thinking_enabled,
                completion_diagnostics: completion_diagnostics.clone(),
                ..Default::default()
            },
        )
        .await
    }
}
