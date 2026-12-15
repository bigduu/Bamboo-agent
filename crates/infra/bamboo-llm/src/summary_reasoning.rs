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
            // Explicit request and role choices returned above. Only the
            // automatic provider default is subject to this model's floor.
            Some(Capability::Required { minimum }) => [default, minimum]
                .into_iter()
                .flatten()
                .filter(|e| *e != Disabled)
                .max_by_key(|effort| match effort {
                    Disabled => 0,
                    Low => 1,
                    ReasoningEffort::Medium => 2,
                    ReasoningEffort::High => 3,
                    ReasoningEffort::Xhigh => 4,
                    ReasoningEffort::Max => 5,
                }),
            None | Some(Capability::Optional) => default,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{provider_factory::create_provider_from_instance, Config};
    use bamboo_domain::Message;
    use serde_json::json;
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

    #[test]
    fn required_effort_uses_the_higher_enabled_level_or_leaves_it_unset() {
        use ReasoningEffort::{Disabled, High, Low, Max, Medium, Xhigh};
        let options = LLMRequestOptions {
            request_purpose: Some("compression".into()),
            ..Default::default()
        };
        let levels = [
            None,
            Some(Disabled),
            Some(Low),
            Some(Medium),
            Some(High),
            Some(Xhigh),
            Some(Max),
        ];
        for (i, minimum) in levels.into_iter().enumerate() {
            let policy =
                SummaryReasoning::parse(Some(&json!({"m":{"mode":"required","minimum":minimum}})));
            for (j, default) in levels.into_iter().enumerate() {
                let expected = levels[i.max(j)].filter(|value| *value != Disabled);
                assert_eq!(
                    policy.effort("openai", "m", Some(&options), default),
                    expected,
                    "minimum={minimum:?}, default={default:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn compression_controls_on_direct_and_proxied_requests() {
        use ReasoningEffort::{Disabled, High, Low, Medium};
        let config = json!({
            "must": {"mode": "required", "minimum": "low"},
            "deep": {"mode": "required", "minimum": "high"},
            "auto": {"mode": "required"},
            "may": {"mode": "optional"},
            "absent": {"mode": "unsupported"},
        });
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string("data: [DONE]\n\n"),
            )
            .mount(&server)
            .await;
        for proxy in [true, false] {
            for (name, default, explicit, purpose, expected) in [
                ("must", Disabled, None, "compression", Some("low")),
                ("auto", Disabled, None, "compression", None),
                ("may", Disabled, None, "compression", Some("none")),
                ("absent", Disabled, None, "compression", None),
                ("unknown", Disabled, None, "compression", Some("none")),
                (
                    "must",
                    Disabled,
                    Some(Disabled),
                    "compression",
                    Some("none"),
                ),
                ("absent", Disabled, Some(High), "compression", Some("high")),
                ("must", Disabled, None, "agent_loop", Some("none")),
                ("must", High, None, "compression", Some("high")),
                ("deep", Medium, Some(Low), "compression", Some("low")),
                ("deep", Medium, None, "agent_loop", Some("medium")),
                ("deep", Medium, None, "compression", Some("high")),
            ] {
                let instance = serde_json::from_value(json!({
                    "provider_type": if proxy { "bodhi" } else { "openai" },
                    "api_key": "fixture",
                    "base_url": server.uri(),
                    "reasoning_effort": default,
                    "summary_reasoning": config,
                }))
                .unwrap();
                let provider = create_provider_from_instance(
                    &Config::default(),
                    &instance,
                    Default::default(),
                )
                .await
                .unwrap();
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
        assert_eq!(server.received_requests().await.unwrap().len(), 24);
    }
}
