//! Resolve automatic compression controls at the selected provider instance.
//! Model aliases are local to the instance. Unknown routes inherit its default.
use crate::provider::LLMRequestOptions;
use bamboo_domain::ReasoningEffort;
use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
enum Capability {
    Required { minimum: Option<ReasoningEffort> },
    Optional,
    Unsupported,
}

#[derive(Default, Debug, Clone)]
pub(crate) struct SummaryReasoning(BTreeMap<String, Capability>);

impl SummaryReasoning {
    pub(crate) fn parse(config: Option<&serde_json::Value>) -> Self {
        let mut policies = Self::default();
        if let Some(models) = config.and_then(|v| v.as_object()) {
            for (name, spec) in models {
                if let Ok(value) = Capability::deserialize(spec) {
                    policies.0.insert(name.clone(), value);
                } else {
                    tracing::warn!("Ignoring invalid summary reasoning declaration");
                }
            }
        }
        policies
    }

    pub(crate) fn effort(
        &self,
        protocol: &str,
        model: &str,
        options: Option<&LLMRequestOptions>,
        default: Option<ReasoningEffort>,
    ) -> Option<ReasoningEffort> {
        use ReasoningEffort::{Disabled, Low};
        let Some(opts) = options else { return default };
        if opts.request_purpose.as_deref() != Some("compression") || opts.reasoning_effort.is_some()
        {
            return opts.reasoning_effort.or(default);
        }
        let declared = self.0.get(model).copied().or_else(|| match protocol {
            "openai" if model == crate::providers::openai::GPT_6_3_ASTRA => {
                Some(Capability::Required { minimum: Some(Low) })
            }
            "gemini"
                if crate::providers::gemini::reasoning_control_for_model(model)
                    == crate::providers::gemini::GeminiReasoningControl::Unsupported =>
            {
                Some(Capability::Unsupported)
            }
            _ => None,
        });
        match declared {
            Some(Capability::Unsupported) => None,
            Some(Capability::Required { minimum }) => default
                .filter(|e| *e != Disabled)
                .or(minimum.filter(|e| *e != Disabled)),
            None | Some(Capability::Optional) => default,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        providers::{bodhi::BodhiProvider, openai::OpenAIProvider},
        LLMProvider,
    };
    use bamboo_domain::Message;
    use serde_json::json;
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn compression_controls_on_direct_and_proxied_requests() {
        use ReasoningEffort::{Disabled, High};
        let config = json!({"must":{"mode":"required","minimum":"low"},"auto":{"mode":"required"},"may":{"mode":"optional"},"absent":{"mode":"unsupported"}});
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string("data: [DONE]\n\n"),
            )
            .mount(&server)
            .await;
        for proxy in [false, true] {
            let provider: Box<dyn LLMProvider> = if proxy {
                Box::new(
                    BodhiProvider::new("fixture")
                        .with_base_url(server.uri())
                        .with_target_provider("openai")
                        .with_reasoning_effort(Some(Disabled))
                        .with_summary_reasoning(Some(&config)),
                )
            } else {
                Box::new(
                    OpenAIProvider::new("fixture")
                        .with_base_url(server.uri())
                        .with_reasoning_effort(Some(Disabled))
                        .with_summary_reasoning(Some(&config)),
                )
            };
            for (name, explicit, purpose, expected) in [
                ("must", None, "compression", Some("low")),
                ("auto", None, "compression", None),
                ("may", None, "compression", Some("none")),
                ("absent", None, "compression", None),
                ("unknown", None, "compression", Some("none")),
                ("must", Some(Disabled), "compression", Some("none")),
                ("absent", Some(High), "compression", Some("high")),
                ("must", None, "agent_loop", Some("none")),
            ] {
                let options = LLMRequestOptions {
                    request_purpose: Some(purpose.into()),
                    reasoning_effort: explicit,
                    ..Default::default()
                };
                let _stream = provider
                    .chat_stream_with_options(
                        &[Message::user("fixture")],
                        &[],
                        Some(100),
                        name,
                        Some(&options),
                    )
                    .await
                    .unwrap();
                let requests = server.received_requests().await.unwrap();
                let request = requests.last().unwrap();
                assert_eq!(request.url.path().contains("/proxy/"), proxy);
                let body: serde_json::Value = request.body_json().unwrap();
                assert_eq!(
                    body.get("reasoning_effort"),
                    expected.map(|e| json!(e)).as_ref(),
                    "{proxy} {name}"
                );
            }
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 16);
    }
}
