use super::{BodhiProvider, Inference};
use crate::provider::{LLMError, LLMStream, Result};
use crate::providers::common::{
    openai_compat::{
        openai_compat_chat_stream_from_sse, parse_chat_frame, send_chat_completions,
        ChatCompletionsCorrection, ChatCompletionsResponse,
    },
    request_overrides,
};
use bamboo_domain::ReasoningEffort;
use reqwest::{header::HeaderMap, Response};
use serde_json::{json, Value};

impl Inference<'_, BodhiProvider> {
    fn prepare(&self, body: &mut Value, endpoint: &'static str) -> Result<HeaderMap> {
        request_overrides::mask_and_prepare_agent_request(
            body,
            &self.provider.core.masking_config,
            None,
            endpoint,
            self.model,
        )?;
        self.provider
            .build_headers(endpoint, Some(self.model), self.session_id())
    }

    async fn send(
        &self,
        name: &str,
        url: String,
        headers: HeaderMap,
        body: Value,
    ) -> Result<Response> {
        let response =
            crate::retry::send_provider_request(&crate::retry::global(), "Bodhi", || {
                self.provider
                    .core
                    .client
                    .post(&url)
                    .headers(headers.clone())
                    .json(&body)
            })
            .await?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await?;
            return Err(LLMError::Api(format!(
                "Bodhi/{name} proxy HTTP {status}: {text}"
            )));
        }
        Ok(response)
    }

    pub(super) async fn proxy_chat(&self) -> Result<LLMStream> {
        let choice = self
            .required_tool
            .map(|name| json!({"type":"function","function":{"name":name}}));
        let mut body = self.chat_body(
            choice,
            #[cfg(feature = "litellm-wire-types")]
            self.provider.litellm_wire_types,
        );
        let headers = self.prepare(&mut body, request_overrides::ENDPOINT_CHAT_COMPLETIONS)?;
        let url = self.provider.proxy_url("v1/chat/completions");
        let allow_disable_correction = self.purpose() == "compression"
            && self.options.and_then(|o| o.reasoning_effort) == Some(ReasoningEffort::Disabled);
        let response = match send_chat_completions(
            &crate::retry::global(),
            "Bodhi",
            |body| {
                self.provider
                    .core
                    .client
                    .post(&url)
                    .headers(headers.clone())
                    .json(body)
            },
            body,
            if allow_disable_correction {
                ChatCompletionsCorrection::ReasoningDisable
            } else {
                ChatCompletionsCorrection::None
            },
        )
        .await?
        {
            ChatCompletionsResponse::Streaming(response) => response,
            ChatCompletionsResponse::Rejected { status, body, .. } => {
                return Err(LLMError::Api(format!(
                    "Bodhi/OpenAI proxy HTTP {status}: {body}"
                )));
            }
        };

        let completion_diagnostics = crate::provider::current_completion_diagnostics();
        let stream = openai_compat_chat_stream_from_sse(response, move |event, data| {
            if data.trim().is_empty() {
                return Ok(Vec::new());
            }
            parse_chat_frame(data, |frame| {
                if let Some(diagnostics) = &completion_diagnostics {
                    diagnostics.observe_event(event, frame);
                }
            })
        });
        Ok(stream)
    }

    pub(super) async fn proxy_messages(&self) -> Result<LLMStream> {
        use crate::providers::anthropic::{
            anthropic_response_stream, apply_cache_ttl_header, apply_required_tool_choice,
            build_anthropic_proxy_request, AnthropicStreamState,
        };
        use std::sync::{Arc, Mutex};

        let cache_plan = self.options.and_then(|o| o.cache.as_ref());
        crate::image_budget::validate_tool_image_budget(self.messages).map_err(LLMError::Api)?;
        let max_tokens =
            crate::provider::required_messages_output_limit(self.provider, self.model, self.limit)
                .await?;
        let mut body = build_anthropic_proxy_request(
            self.messages,
            self.tools,
            self.model,
            max_tokens,
            self.effort,
            cache_plan,
            #[cfg(feature = "litellm-wire-types")]
            self.provider.litellm_wire_types,
        )?;
        #[cfg(feature = "litellm-wire-types")]
        let prepared_budget = body
            .pointer("/thinking/budget_tokens")
            .and_then(Value::as_u64);

        apply_required_tool_choice(&mut body, self.required_tool);
        request_overrides::mask_and_prepare_agent_request(
            &mut body,
            &self.provider.core.masking_config,
            None,
            request_overrides::ENDPOINT_MESSAGES,
            self.model,
        )?;
        #[cfg(feature = "litellm-wire-types")]
        if self.provider.litellm_wire_types {
            crate::providers::anthropic::finalize_litellm_anthropic_proxy_request(
                &mut body,
                self.model,
                prepared_budget,
            )?;
        }

        let mut headers = self.provider.build_headers(
            request_overrides::ENDPOINT_MESSAGES,
            Some(self.model),
            self.session_id(),
        )?;
        apply_cache_ttl_header(&mut headers, cache_plan);

        let response = self
            .send(
                "Anthropic",
                self.provider.proxy_url("v1/messages"),
                headers,
                body,
            )
            .await?;
        let mut state = AnthropicStreamState::default();
        state.completion_diagnostics = crate::provider::current_completion_diagnostics();
        Ok(anthropic_response_stream(
            response,
            Arc::new(Mutex::new(state)),
        ))
    }

    pub(super) async fn proxy_gemini(&self) -> Result<LLMStream> {
        use crate::providers::gemini;
        crate::image_budget::validate_tool_image_budget(self.messages).map_err(LLMError::Api)?;
        let mut body = self.gemini_body(
            #[cfg(feature = "litellm-wire-types")]
            self.provider
                .litellm_wire_types
                .then(gemini::LiteLlmRequestOptions::default),
        )?;
        gemini::apply_required_tool_choice(&mut body, self.required_tool);
        let headers = self.prepare(
            &mut body,
            request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT,
        )?;
        let url = self.provider.proxy_url(&format!(
            "v1beta/models/{}:streamGenerateContent?alt=sse",
            self.model
        ));
        let response = self.send("Gemini", url, headers, body).await?;
        Ok(gemini::proxy_stream(
            response,
            #[cfg(feature = "litellm-wire-types")]
            self.provider.litellm_wire_types,
        ))
    }
}
