use super::{OpenAIProvider, GPT_6_3_ASTRA};
use crate::provider::LLMError;
use crate::providers::common::request_overrides;
use bamboo_config::OpenAiWireProtocol;
use reqwest::Client;
use serde_json::Value;

pub(super) enum InferenceRoute {
    Legacy,
    Chat(Client),
    Responses(Client),
}

impl OpenAIProvider {
    /// Pin inference without changing redirect behavior for model discovery.
    pub(crate) fn with_pinned_inference_protocol(
        mut self,
        protocol: OpenAiWireProtocol,
        client: Client,
    ) -> Self {
        self.route = match protocol {
            OpenAiWireProtocol::Legacy => InferenceRoute::Legacy,
            OpenAiWireProtocol::ChatCompletions => InferenceRoute::Chat(client),
            OpenAiWireProtocol::Responses => InferenceRoute::Responses(client),
        };
        self
    }

    pub(super) fn inference_client(&self) -> &Client {
        match &self.route {
            InferenceRoute::Legacy => &self.core.client,
            InferenceRoute::Chat(client) | InferenceRoute::Responses(client) => client,
        }
    }

    pub(super) fn pinned_redirect_error(&self, status: reqwest::StatusCode) -> Option<LLMError> {
        (!matches!(self.route, InferenceRoute::Legacy) && status.is_redirection()).then(|| {
            LLMError::RequestFailed(format!(
                "The pinned OpenAI inference endpoint returned HTTP {status}. Redirects are disabled for explicit protocols; configure the final base URL."
            ))
        })
    }

    pub(super) fn responses_error(&self, status: reqwest::StatusCode, body: &str) -> LLMError {
        if matches!(self.route, InferenceRoute::Responses(_))
            && matches!(status.as_u16(), 400 | 404 | 405 | 409 | 415 | 422)
            && requests_chat_completions(body)
        {
            return LLMError::RequestFailed(
                "This provider instance is pinned to responses, but the upstream requires Chat Completions. Select chat_completions explicitly for this instance or choose a model that supports Responses.".into(),
            );
        }
        LLMError::Api(format!("HTTP {status}: {body}"))
    }

    fn matches_model_pattern(pattern: &str, model: &str) -> bool {
        let p = pattern.trim().to_ascii_lowercase();
        if p.is_empty() {
            return false;
        }

        let m = model.trim().to_ascii_lowercase();

        // Support a single trailing wildcard for simple prefix matching: "gpt-5*"
        if let Some(prefix) = p.strip_suffix('*') {
            return m.starts_with(prefix);
        }

        m == p
    }

    pub(super) fn uses_responses_api(&self, model: &str) -> bool {
        match self.route {
            InferenceRoute::Chat(_) => false,
            InferenceRoute::Responses(_) => true,
            // Astra requires Responses for tool calls. Choose the same protocol
            // for the whole conversation, including turns without tools.
            InferenceRoute::Legacy if model == GPT_6_3_ASTRA => true,
            InferenceRoute::Legacy => self
                .responses_only_models
                .iter()
                .any(|p| Self::matches_model_pattern(p, model)),
        }
    }

    pub(super) fn is_official_base_url(&self) -> bool {
        let normalized = self.core.base_url.trim_end_matches('/');
        normalized.eq_ignore_ascii_case("https://api.openai.com")
            || normalized.eq_ignore_ascii_case("https://api.openai.com/v1")
    }

    pub(super) fn uses_native_chat_token_limit(&self) -> bool {
        reqwest::Url::parse(&self.core.base_url).is_ok_and(|url| {
            url.scheme() == "https"
                && url.host_str().is_some_and(|host| {
                    host == "api.openai.com" || host.ends_with(".openai.azure.com")
                })
        })
    }

    pub(super) fn uses_legacy_compression_limit(&self, model: &str) -> bool {
        !self.uses_responses_api(model)
            && !self.uses_native_chat_token_limit()
            && self.core.default_reasoning_effort.is_none()
            && !request_overrides::chat_completions_controls_overridden(
                self.core.request_overrides.as_ref(),
                model,
            )
            && !crate::retry::work_request_budget_active()
    }
}

/// A reference to the Chat endpoint in an unrelated parameter error is
/// insufficient. Look for an instruction to use it or an explicit requirement.
fn requests_chat_completions(body: &str) -> bool {
    let parsed = serde_json::from_str::<Value>(body).ok();
    let message = match parsed.as_ref() {
        Some(value) => {
            let error = value.get("error").unwrap_or(value);
            if error
                .get("param")
                .and_then(Value::as_str)
                .is_some_and(|param| !param.is_empty() && param != "model")
            {
                return false;
            }
            error
                .get("message")
                .unwrap_or(error)
                .as_str()
                .unwrap_or_default()
        }
        None => body,
    };
    let lower = message.to_ascii_lowercase();
    lower
        .split(['.', ';', ':', '\n', '?', '!'])
        .any(|sentence| {
            let sentence = sentence.trim();
            let target = [
                "use ",
                "please use ",
                "did you mean to use ",
                "this model only supports ",
                "this model requires ",
                "this model is only supported on ",
                "only supports ",
            ]
            .into_iter()
            .find_map(|prefix| sentence.strip_prefix(prefix));
            let Some(target) = target else { return false };
            let target = target.strip_prefix("the ").unwrap_or(target);
            let target = target.strip_suffix(" instead").unwrap_or(target);
            let target = target
                .strip_suffix(" endpoint")
                .or_else(|| target.strip_suffix(" api"))
                .unwrap_or(target);
            matches!(
                target.trim_matches('`'),
                "chat completions"
                    | "chat_completions"
                    | "/chat/completions"
                    | "v1/chat/completions"
                    | "/v1/chat/completions"
            )
        })
}
