use super::{observe_output_limits, stream, OpenAIProvider};
use crate::provider::{
    required_tool_from_options, LLMError, LLMProvider, LLMRequestOptions, LLMStream, Result,
};
use crate::providers::common::{
    log_identity, looks_like_previous_response_not_found_error,
    openai_compat::{
        looks_like_responses_only_error, send_chat_completions, use_chat_completion_limit,
        ChatCompletionsCorrection, ChatCompletionsResponse,
    },
    openai_responses::{
        retain_provider_transcript_family, scope_agent_tool_search_history, ResponsesInputSource,
        ResponsesRequest, ResponsesToolSearchExecution,
    },
    request_overrides::{self, ENDPOINT_CHAT_COMPLETIONS, ENDPOINT_RESPONSES},
};
use bamboo_config::OpenAiWireProtocol;
use bamboo_domain::{CapabilityLoadingMode, Message, ProviderFamily, ReasoningEffort, ToolSchema};
use serde_json::{json, Value};

pub(super) struct Inference<'a> {
    provider: &'a OpenAIProvider,
    messages: &'a [Message],
    tools: &'a [ToolSchema],
    limit: Option<u32>,
    model: &'a str,
    options: Option<&'a LLMRequestOptions>,
    effort: Option<ReasoningEffort>,
    pub(super) required_tool: Option<&'a str>,
}

#[derive(Clone, Copy)]
enum Endpoint {
    Chat,
    Responses(CapabilityLoadingMode),
}

impl Endpoint {
    fn name(self) -> &'static str {
        match self {
            Self::Chat => ENDPOINT_CHAT_COMPLETIONS,
            Self::Responses(_) => ENDPOINT_RESPONSES,
        }
    }
}

impl<'a> Inference<'a> {
    pub(super) fn new(
        provider: &'a OpenAIProvider,
        messages: &'a [Message],
        tools: &'a [ToolSchema],
        limit: Option<u32>,
        model: &'a str,
        options: Option<&'a LLMRequestOptions>,
        effort: Option<ReasoningEffort>,
    ) -> Result<Self> {
        let required_tool = required_tool_from_options(options, tools)?;
        Ok(Self {
            provider,
            messages,
            tools,
            limit,
            model,
            options,
            effort,
            required_tool,
        })
    }

    fn purpose(&self) -> &str {
        self.options
            .and_then(|o| o.request_purpose.as_deref())
            .unwrap_or("unknown")
    }

    fn session_id(&self) -> Option<&str> {
        self.options.and_then(|o| o.session_id.as_deref())
    }

    fn session(&self) -> &str {
        self.session_id().unwrap_or("unknown-session")
    }

    fn reasoning_source(&self) -> &'static str {
        if self.options.and_then(|o| o.reasoning_effort).is_some() {
            "request"
        } else if self.provider.core.default_reasoning_effort.is_some() {
            "provider_default"
        } else {
            "none"
        }
    }

    fn finalize(&self, body: &mut Value, endpoint: Endpoint) -> Result<()> {
        let core = &self.provider.core;
        let overrides = core.request_overrides.as_ref();
        request_overrides::validate_budgeted_overrides(
            overrides,
            endpoint.name(),
            Some(self.model),
        )?;
        request_overrides::apply_overrides_to_body(
            body,
            overrides,
            endpoint.name(),
            Some(self.model),
        );
        if let Some(name) = self.required_tool {
            body["tool_choice"] = match endpoint {
                Endpoint::Chat => json!({"type":"function","function":{"name":name}}),
                Endpoint::Responses(_) => json!({"type":"function","name":name}),
            };
        }
        if let Endpoint::Responses(mode) = endpoint {
            if self.purpose() == "agent_loop" {
                scope_agent_tool_search_history(body, self.tools, mode);
            }
        }
        request_overrides::mask_and_prepare_agent_request(
            body,
            &core.masking_config,
            overrides,
            endpoint.name(),
            self.model,
        )
    }

    fn sender(
        &self,
        endpoint: Endpoint,
    ) -> Result<impl Fn(&Value) -> reqwest::RequestBuilder + '_> {
        let headers =
            self.provider
                .build_headers(endpoint.name(), Some(self.model), self.session_id())?;
        let path = match endpoint {
            Endpoint::Chat => "chat/completions",
            Endpoint::Responses(_) => "responses",
        };
        let url = format!("{}/{path}", self.provider.core.base_url);
        Ok(move |body: &Value| {
            observe_output_limits(
                endpoint.name(),
                body,
                self.limit,
                self.session(),
                self.purpose(),
            );
            self.provider
                .inference_client()
                .post(&url)
                .headers(headers.clone())
                .json(body)
        })
    }

    pub(super) async fn responses(&self, mode: CapabilityLoadingMode) -> Result<LLMStream> {
        let mut options = self.options.and_then(|o| o.responses.clone());
        if let Some(opts) = &mut options {
            retain_provider_transcript_family(opts, ProviderFamily::OpenAi);
        }
        let endpoint = Endpoint::Responses(mode);
        let mut initial = true;
        loop {
            let (mut body, input_selection) = ResponsesRequest {
                model: self.model,
                messages: self.messages,
                tools: self.tools,
                max_output_tokens: self.limit,
                reasoning_effort: self.effort,
                responses_options: options.as_ref(),
                parallel_tool_calls: self.options.and_then(|o| o.parallel_tool_calls),
                cache_plan: self
                    .options
                    .filter(|_| self.provider.explicit_prompt_cache)
                    .and_then(|o| o.cache.as_ref()),
                capability_loading_mode: mode,
                tool_search_execution: self
                    .provider
                    .tool_search_execution
                    .unwrap_or(ResponsesToolSearchExecution::Client),
            }
            .build();
            self.finalize(&mut body, endpoint)?;
            self.provider
                .observe_responses_wire(&body, options.as_ref(), self.session());
            if initial {
                let input_source = match input_selection.source {
                    ResponsesInputSource::Explicit => "explicit",
                    ResponsesInputSource::Generic => "generic",
                };
                let prompt_cache_affinity_hint = body
                    .get("prompt_cache_key")
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.trim().is_empty());
                tracing::info!(target: super::LOG_TARGET,
                    "[session_hash={}] OpenAI request protocol=responses model_hash={} reasoning_effort={} wire_reasoning_effort={} reasoning_source={} request_reasoning_enabled={} planned_max_output_tokens={} input_source={} input_messages_before={} input_messages_after={} duplicate_system_fallback={} explicit_prompt_cache={} prompt_cache_affinity_hint={} cache_hit_guaranteed=false purpose_hash={}",
                    log_identity(self.session()),
                    log_identity(self.model),
                    self.effort
                        .map(ReasoningEffort::as_str)
                        .unwrap_or("none"),
                    OpenAIProvider::wire_reasoning_effort_label(&body, "/reasoning/effort"),
                    self.reasoning_source(),
                    self.effort.is_some(),
                    self.limit
                        .map(|tokens| tokens.to_string())
                        .unwrap_or_else(|| "none".to_string()),
                    input_source,
                    input_selection.original_len,
                    input_selection.effective_len,
                    input_selection.fallback_removed_duplicate_system,
                    self.provider.explicit_prompt_cache,
                    prompt_cache_affinity_hint,
                    log_identity(self.purpose())
                );
            }
            let send = self.sender(endpoint)?;
            let response =
                crate::retry::send_provider_request(&crate::retry::global(), "OpenAI", || {
                    send(&body)
                })
                .await?;
            let status = response.status();
            if status.is_success() {
                let retain = options.as_ref().is_some_and(|o| o.retain_protocol_events);
                let parser = self
                    .provider
                    .responses_sse_parser(self.model, self.effort, retain);
                return Ok(stream::responses(response, parser, self.model));
            }
            if let Some(error) = self.provider.pinned_redirect_error(status) {
                return Err(error);
            }
            let text = response.text().await?;
            let continuation = options.as_mut().filter(|o| {
                o.previous_response_id
                    .as_deref()
                    .is_some_and(|id| !id.trim().is_empty())
            });
            let Some(opts) = continuation
                .filter(|_| looks_like_previous_response_not_found_error(status, &text))
            else {
                return Err(self.provider.responses_error(status, &text));
            };
            tracing::warn!(target: super::LOG_TARGET,
                "OpenAI /responses could not find previous_response_id for model_hash {}; retrying without stateful continuation. upstream_response_bytes={}",
                log_identity(self.model),
                text.len()
            );

            opts.previous_response_id = None;
            initial = false;
        }
    }

    pub(super) async fn chat(&self) -> Result<LLMStream> {
        let model = self.model;
        let request_purpose = self.purpose();
        let reasoning_effort = self.effort;
        let request_reasoning_effort = self.options.and_then(|o| o.reasoning_effort);
        let mut body = self.provider.build_chat_completions_body(
            model,
            self.messages,
            self.tools,
            self.limit,
            self.effort,
            self.options.and_then(|o| o.parallel_tool_calls),
        );
        let compression = request_purpose == "compression";
        let legacy_compression_limit =
            compression && self.provider.uses_legacy_compression_limit(model);
        if compression && !legacy_compression_limit {
            use_chat_completion_limit(&mut body);
        }

        self.finalize(&mut body, Endpoint::Chat)?;
        tracing::info!(target: super::LOG_TARGET,
            "[session_hash={}] OpenAI request protocol=chat_completions model_hash={} reasoning_effort={} wire_reasoning_effort={} reasoning_source={} request_reasoning_enabled={} planned_max_output_tokens={} purpose_hash={}",
            log_identity(self.session()),
            log_identity(self.model),
            self.effort
                .map(ReasoningEffort::as_str)
                .unwrap_or("none"),
            OpenAIProvider::wire_reasoning_effort_label(&body, "/self.effort"),
            self.reasoning_source(),
            self.effort.is_some(),
            self.limit
                .map(|tokens| tokens.to_string())
                .unwrap_or_else(|| "none".to_string()),
            log_identity(self.purpose())
        );
        let correction = match (request_purpose, request_reasoning_effort) {
            ("compression", Some(ReasoningEffort::Disabled))
                if !self.provider.is_official_base_url() =>
            {
                ChatCompletionsCorrection::ReasoningDisable
            }
            ("compression", None) if reasoning_effort.is_none() && legacy_compression_limit => {
                ChatCompletionsCorrection::CompressionTokenLimit
            }
            _ => ChatCompletionsCorrection::None,
        };

        let send = self.sender(Endpoint::Chat)?;
        match send_chat_completions(&crate::retry::global(),"OpenAI",send,body,correction).await?{
            ChatCompletionsResponse::Streaming(response)=>Ok(stream::chat(response,model,reasoning_effort)),
            ChatCompletionsResponse::Rejected {
                status,
                body,
                corrected_disable: false,
            } if self.provider.wire_protocol == OpenAiWireProtocol::Legacy
                && looks_like_responses_only_error(status, &body) =>
            {

            self.check_tool_choice().await?;
                tracing::info!(target: super::LOG_TARGET,
                    "OpenAI chat/completions rejected model_hash {}; retrying via /responses",
                    log_identity(model)
                );

            self.responses(CapabilityLoadingMode::LegacyFullCatalog).await
            }
            ChatCompletionsResponse::Rejected { status, body, .. }
                if self.provider.wire_protocol == OpenAiWireProtocol::ChatCompletions
                    && looks_like_responses_only_error(status, &body) =>
            {
                Err(LLMError::RequestFailed(
                    "The upstream rejected Chat Completions and requested Responses. This provider instance is pinned to chat_completions; select responses explicitly if supported.".into(),
                ))
            }
            ChatCompletionsResponse::Rejected { status, body, .. } => {
                if let Some(error) = self.provider.pinned_redirect_error(status) {
                    return Err(error);
                }
                Err(LLMError::Api(format!("HTTP {status}: {body}")))
            }

        }
    }

    async fn check_tool_choice(&self) -> Result<()> {
        let model = self.model;
        let chat_choice = self.provider.request_tool_selection(model).await?;
        let responses_choice = request_overrides::configured_tool_selection(
            self.provider.core.request_overrides.as_ref(),
            request_overrides::ENDPOINT_RESPONSES,
            model,
        )?;
        if self
            .required_tool
            .map_or(chat_choice != responses_choice, |name| {
                !chat_choice.allows(name) || !responses_choice.allows(name)
            })
        {
            return Err(LLMError::RequestFailed(
                        "OpenAI protocol fallback would change the configured tool choice; configure this model for Responses explicitly".into(),
                    ));
        }

        Ok(())
    }
}
