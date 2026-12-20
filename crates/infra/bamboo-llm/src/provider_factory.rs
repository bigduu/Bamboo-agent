//! Provider Factory
//!
//! Creates LLM providers based on configuration.

use crate::provider::{LLMError, LLMProvider};
use crate::providers::{AnthropicProvider, BodhiProvider, GeminiProvider, OpenAIProvider};
use bamboo_config::paths::bamboo_dir;
use bamboo_config::{Config, ProviderInstanceConfig};
use reqwest::Client;
use std::sync::Arc;

/// Provider types offered when creating a new instance.
pub const AVAILABLE_PROVIDERS: &[&str] = &["openai", "anthropic", "gemini"];

/// Provider-instance setting for the experimental LiteLLM wire adapters.
pub const LITELLM_WIRE_TYPES_CONFIG_KEY: &str = "litellm_wire_types";

/// Supported configured types, including the existing Bodhi gateway adapter.
pub fn is_configured_provider_type(provider_type: &str) -> bool {
    AVAILABLE_PROVIDERS.contains(&provider_type) || provider_type == "bodhi"
}

fn litellm_wire_types_override(instance: &ProviderInstanceConfig) -> Option<bool> {
    instance
        .extra
        .get(LITELLM_WIRE_TYPES_CONFIG_KEY)
        .and_then(serde_json::Value::as_bool)
}

/// Effective adapter setting, or `None` if this build or provider does not support it.
pub fn effective_litellm_wire_types(instance: &ProviderInstanceConfig) -> Option<bool> {
    let target = if instance.provider_type == "bodhi" {
        instance
            .extra
            .get("target_provider")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("openai")
    } else {
        instance.provider_type.as_str()
    };
    (cfg!(feature = "litellm-wire-types") && matches!(target, "anthropic" | "openai" | "gemini"))
        .then(|| litellm_wire_types_override(instance).unwrap_or(false))
}

fn validate_litellm_build_support(
    instance: &ProviderInstanceConfig,
    compiled: bool,
) -> Result<(), LLMError> {
    if !compiled && litellm_wire_types_override(instance) == Some(true) {
        return Err(LLMError::Api(
            "litellm_wire_types requires a build with the litellm-wire-types feature".into(),
        ));
    }
    Ok(())
}

fn build_http_client(config: &Config) -> Result<Client, LLMError> {
    crate::http_client::build_http_client(config)
}

/// Create a provider based on the current configuration
pub async fn create_provider(config: &Config) -> Result<Arc<dyn LLMProvider>, LLMError> {
    let app_data_dir = bamboo_dir();
    create_provider_with_dir(config, app_data_dir).await
}

/// Create a provider with explicit app_data_dir
pub async fn create_provider_with_dir(
    config: &Config,
    app_data_dir: std::path::PathBuf,
) -> Result<Arc<dyn LLMProvider>, LLMError> {
    let provider_key = config.effective_default_provider();
    if let Some(instance) = config.provider_instances.get(provider_key) {
        create_provider_from_instance(config, instance, app_data_dir).await
    } else {
        create_provider_by_name(config, provider_key, app_data_dir).await
    }
}

/// Create a single named provider.
///
/// The name must be a supported configured provider type.
pub async fn create_provider_by_name(
    config: &Config,
    provider_name: &str,
    app_data_dir: std::path::PathBuf,
) -> Result<Arc<dyn LLMProvider>, LLMError> {
    if !is_configured_provider_type(provider_name) {
        return Err(LLMError::Auth(format!(
            "Unknown provider: {provider_name}. Available providers: {}",
            AVAILABLE_PROVIDERS.join(", ")
        )));
    }

    // Legacy compatibility seam. Runtime instance paths call
    // `create_provider_from_instance` directly and never project an instance
    // back into `Config.providers`.
    let mut legacy = config.clone();
    legacy.provider_instances.clear();
    let mut instance = bamboo_config::synthesize_legacy_instances(&legacy)
        .into_iter()
        .find_map(|(_, instance)| (instance.provider_type == provider_name).then_some(instance))
        .ok_or_else(|| {
            LLMError::Auth(format!(
                "{} configuration required",
                provider_display_name(provider_name)
            ))
        })?;
    // Legacy callers historically selected a provider independently of its
    // optional discovery flag. Instance-native callers must honor `enabled`.
    instance.enabled = true;
    create_provider_from_instance(config, &instance, app_data_dir).await
}

/// Create a provider directly from the authoritative instance configuration.
///
/// This is intentionally the only factory used by the instance registry. It
/// must not mutate or populate legacy `Config.providers` slots.
pub async fn create_provider_from_instance(
    config: &Config,
    instance: &ProviderInstanceConfig,
    _app_data_dir: std::path::PathBuf,
) -> Result<Arc<dyn LLMProvider>, LLMError> {
    if !instance.enabled {
        return Err(LLMError::Auth(format!(
            "Provider instance of type '{}' is disabled",
            instance.provider_type
        )));
    }
    if instance.base_url.as_deref() == Some(bamboo_config::INVALID_RUNTIME_PROVIDER_BASE_URL) {
        return Err(LLMError::Api(format!(
            "Invalid BAMBOO_{}_BASE_URL",
            instance.provider_type.to_ascii_uppercase()
        )));
    }

    let wire_protocol = instance
        .openai_wire_protocol()
        .map_err(LLMError::Api)?
        .unwrap_or_default();
    let overrides = bamboo_config::model_vision_overrides(instance).map_err(LLMError::Api)?;
    let masking_config = config.keyword_masking.clone();
    let direct_magpie = instance
        .extra
        .contains_key(bamboo_config::MAGPIE_MANAGEMENT_KEY);
    if direct_magpie {
        validate_magpie_transport(instance, wire_protocol)?;
    }
    let magpie = crate::magpie::Gateway::for_instance(instance, direct_magpie)?;
    let http_client = match magpie
        .as_ref()
        .and_then(crate::magpie::Gateway::managed_client)
    {
        Some(client) => client,
        None => build_http_client(config)?,
    };
    validate_litellm_build_support(instance, cfg!(feature = "litellm-wire-types"))?;
    #[cfg(feature = "litellm-wire-types")]
    let use_litellm_wire_types = effective_litellm_wire_types(instance) == Some(true);

    let provider: std::result::Result<Arc<dyn LLMProvider>, LLMError> = match instance
        .provider_type
        .as_str()
    {
        "openai" => {
            if instance.api_key.is_empty() {
                return Err(LLMError::Auth("OpenAI API key is required".to_string()));
            }

            let mut provider =
                OpenAIProvider::new(&instance.api_key).with_client(http_client.clone());
            if wire_protocol != bamboo_config::OpenAiWireProtocol::Legacy {
                provider = provider.with_pinned_inference_protocol(
                    wire_protocol,
                    if direct_magpie {
                        http_client.clone()
                    } else {
                        crate::http_client::build_pinned_inference_client(config)?
                    },
                );
            }
            #[cfg(feature = "litellm-wire-types")]
            if use_litellm_wire_types {
                provider = provider
                    .with_litellm_chat_messages()
                    .with_litellm_responses_events();
            }

            if let Some(base_url) = &instance.base_url {
                if !base_url.is_empty() {
                    provider = provider.with_base_url(base_url);
                }
            }

            if !instance.responses_only_models.is_empty() {
                provider =
                    provider.with_responses_only_models(instance.responses_only_models.clone());
            }

            let tool_search_execution = instance
                .extra
                .get("tool_search_execution")
                .and_then(serde_json::Value::as_str)
                .and_then(
                    crate::providers::common::openai_responses::ResponsesToolSearchExecution::from_config,
                );
            if let Some(tool_search_execution) = tool_search_execution {
                provider = provider.with_tool_search_execution(tool_search_execution);
            }
            provider = provider
                .with_reasoning_effort(instance.reasoning_effort)
                .with_summary_reasoning(instance.extra.get("summary_reasoning"));
            provider = provider.with_explicit_prompt_cache(
                instance
                    .extra
                    .get(bamboo_config::OPENAI_EXPLICIT_PROMPT_CACHE_CONFIG_KEY)
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(true),
            );
            provider = provider.with_request_overrides(instance.request_overrides.clone());

            Ok(Arc::new(provider.with_masking(masking_config.clone())))
        }

        "anthropic" => {
            if instance.api_key.is_empty() {
                return Err(LLMError::Auth("Anthropic API key is required".to_string()));
            }

            let mut provider =
                AnthropicProvider::new(&instance.api_key).with_client(http_client.clone());
            #[cfg(feature = "litellm-wire-types")]
            if use_litellm_wire_types {
                provider = provider.with_litellm_messages();
            }

            if let Some(base_url) = &instance.base_url {
                if !base_url.is_empty() {
                    provider = provider.with_base_url(base_url);
                }
            }

            if let Some(max_tokens) = instance
                .extra
                .get("max_tokens")
                .and_then(serde_json::Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())
            {
                provider = provider.with_max_tokens(max_tokens);
            }

            provider = provider
                .with_reasoning_effort(instance.reasoning_effort)
                .with_summary_reasoning(instance.extra.get("summary_reasoning"));
            provider = provider.with_request_overrides(instance.request_overrides.clone());
            provider = provider.with_thinking_replay_always(
                instance
                    .extra
                    .get("thinking_replay_always")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
            );

            Ok(Arc::new(provider.with_masking(masking_config.clone())))
        }

        "gemini" => {
            if instance.api_key.is_empty() {
                return Err(LLMError::Auth("Gemini API key is required".to_string()));
            }

            let mut provider =
                GeminiProvider::new(&instance.api_key).with_client(http_client.clone());
            #[cfg(feature = "litellm-wire-types")]
            if use_litellm_wire_types {
                provider = provider.with_litellm_wire_types();
            }

            if let Some(base_url) = &instance.base_url {
                if !base_url.is_empty() {
                    provider = provider.with_base_url(base_url);
                }
            }

            provider = provider
                .with_reasoning_effort(instance.reasoning_effort)
                .with_summary_reasoning(instance.extra.get("summary_reasoning"));
            provider = provider.with_request_overrides(instance.request_overrides.clone());

            Ok(Arc::new(provider.with_masking(masking_config.clone())))
        }

        "bodhi" => {
            if instance.api_key.is_empty() {
                return Err(LLMError::Auth("Bodhi API key is required".to_string()));
            }

            let target_provider = instance
                .extra
                .get("target_provider")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("openai");

            let mut provider =
                BodhiProvider::new(&instance.api_key).with_client(http_client.clone());
            #[cfg(feature = "litellm-wire-types")]
            if use_litellm_wire_types {
                provider = provider.with_litellm_wire_types();
            }

            if let Some(base_url) = &instance.base_url {
                if !base_url.is_empty() {
                    provider = provider.with_base_url(base_url);
                }
            }

            provider = provider
                .with_target_provider(target_provider)
                .with_reasoning_effort(instance.reasoning_effort)
                .with_summary_reasoning(instance.extra.get("summary_reasoning"))
                .with_request_overrides(instance.request_overrides.clone());

            Ok(Arc::new(provider.with_masking(masking_config.clone())))
        }

        _ => Err(LLMError::Auth(format!(
            "Unknown provider: {}. Available providers: {}",
            instance.provider_type,
            AVAILABLE_PROVIDERS.join(", ")
        ))),
    };
    let provider = provider?;
    Ok(Arc::new(crate::model_vision::ModelVisionProvider {
        inner: provider,
        overrides,
        magpie,
    }))
}

fn validate_magpie_transport(
    instance: &ProviderInstanceConfig,
    wire_protocol: bamboo_config::OpenAiWireProtocol,
) -> Result<(), LLMError> {
    let suffix = match instance.provider_type.as_str() {
        "openai" if wire_protocol != bamboo_config::OpenAiWireProtocol::Legacy => "/v1",
        "anthropic" => "/v1",
        "gemini" => "/v1beta",
        _ => {
            return Err(LLMError::Auth(
                "Managed Magpie providers require a pinned inference protocol".into(),
            ));
        }
    };
    let local = instance
        .base_url
        .as_deref()
        .and_then(|url| reqwest::Url::parse(url).ok())
        .is_some_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some_and(|host| {
                    host.trim_start_matches('[')
                        .trim_end_matches(']')
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
                })
                && url.port().is_some_and(|port| port != 0)
                && url.path() == suffix
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        });
    if !local {
        return Err(LLMError::Auth(
            "Managed Magpie providers require a literal loopback endpoint with its selected protocol path".into(),
        ));
    }
    Ok(())
}

/// Validate provider configuration without creating the provider
pub fn validate_provider_config(config: &Config) -> Result<(), LLMError> {
    let provider_name = config.effective_default_provider();
    if config.is_retired_provider_alias(provider_name) {
        return Err(LLMError::Auth(format!(
            "Provider instance '{provider_name}' was retired"
        )));
    }
    if let Some(instance_id) = config.default_provider_instance.as_deref() {
        if let Some(instance) = config.provider_instances.get(instance_id) {
            if !instance.enabled {
                return Err(LLMError::Auth(format!(
                    "Default provider instance '{instance_id}' is disabled"
                )));
            }
            return match instance.provider_type.as_str() {
                "openai" | "anthropic" | "gemini" | "bodhi" => {
                    if instance.api_key.is_empty() {
                        Err(LLMError::Auth(format!(
                            "{} API key is required for provider instance '{instance_id}'",
                            provider_display_name(&instance.provider_type)
                        )))
                    } else {
                        Ok(())
                    }
                }
                other => Err(LLMError::Auth(format!(
                    "Unknown provider type '{other}' for provider instance '{instance_id}'"
                ))),
            };
        }
        if !is_configured_provider_type(instance_id) {
            return Err(LLMError::Auth(format!(
                "Default provider instance '{instance_id}' configuration required"
            )));
        }
    }

    match provider_name {
        "openai" => {
            let openai_config = config
                .providers()
                .openai
                .as_ref()
                .ok_or_else(|| LLMError::Auth("OpenAI configuration required".to_string()))?;

            if openai_config.api_key.is_empty() {
                return Err(LLMError::Auth("OpenAI API key is required".to_string()));
            }

            Ok(())
        }

        "anthropic" => {
            let anthropic_config =
                config.providers().anthropic.as_ref().ok_or_else(|| {
                    LLMError::Auth("Anthropic configuration required".to_string())
                })?;

            if anthropic_config.api_key.is_empty() {
                return Err(LLMError::Auth("Anthropic API key is required".to_string()));
            }

            Ok(())
        }

        "gemini" => {
            let gemini_config = config
                .providers()
                .gemini
                .as_ref()
                .ok_or_else(|| LLMError::Auth("Gemini configuration required".to_string()))?;

            if gemini_config.api_key.is_empty() {
                return Err(LLMError::Auth("Gemini API key is required".to_string()));
            }

            Ok(())
        }

        "bodhi" => {
            let bodhi_config = config
                .providers()
                .bodhi
                .as_ref()
                .ok_or_else(|| LLMError::Auth("Bodhi configuration required".to_string()))?;

            if bodhi_config.api_key.is_empty() {
                return Err(LLMError::Auth("Bodhi API key is required".to_string()));
            }

            Ok(())
        }

        _ => Err(LLMError::Auth(format!("Unknown provider: {provider_name}"))),
    }
}

fn provider_display_name(provider_type: &str) -> &str {
    match provider_type {
        "openai" => "OpenAI",
        "anthropic" => "Anthropic",
        "gemini" => "Gemini",
        "bodhi" => "Bodhi",
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_config::{AnthropicConfig, GeminiConfig, OpenAIConfig, ProviderConfigs};

    fn config_with_provider(provider: &str, providers: ProviderConfigs) -> Config {
        let mut config = Config::default();
        config.provider = provider.to_string();
        *config.providers_mut() = providers;
        config
    }

    #[tokio::test]
    async fn managed_magpie_inference_uses_direct_local_transport_without_redirects() {
        use bamboo_domain::Message;
        use serde_json::json;
        use wiremock::{
            matchers::{method, path},
            Mock, MockServer, ResponseTemplate,
        };

        let proxy = MockServer::start().await;
        let redirect = MockServer::start().await;
        // 127.0.0.2 exposes accidental reliance on the general client's
        // three-host no-proxy list. Avoid a platform-specific alias on macOS.
        let host = if cfg!(target_os = "linux") {
            "127.0.0.2"
        } else {
            "127.0.0.1"
        };
        let gateway = MockServer::builder()
            .listener(std::net::TcpListener::bind((host, 0)).unwrap())
            .start()
            .await;
        let mut config = Config::default();
        config.http_proxy = proxy.uri();
        let work = crate::work_text::WorkTextClient::from_config(&config).unwrap();
        let messages = [Message::user("Synthetic gateway fixture")];
        for (typ, protocol, base, endpoint) in [
            (
                "openai",
                Some("chat_completions"),
                "/v1",
                "/v1/chat/completions",
            ),
            ("openai", Some("responses"), "/v1", "/v1/responses"),
            ("anthropic", None, "/v1", "/v1/messages"),
            (
                "gemini",
                None,
                "/v1beta",
                "/v1beta/models/same-alias:streamGenerateContent",
            ),
        ] {
            Mock::given(method("POST"))
                .and(path(endpoint))
                .respond_with(ResponseTemplate::new(307).insert_header(
                    "location",
                    format!("{}/not-the-selected-gateway", redirect.uri()),
                ))
                .expect(2)
                .mount(&gateway)
                .await;
            let mut raw = json!({
                "provider_type": typ,
                "base_url": format!("{}{base}", gateway.uri()),
                "api_key": "synthetic-only",
                "bamboo_magpie_management_v1": {"protocol":"fixture","routing":"reported_native"},
            });
            if let Some(protocol) = protocol {
                raw["openai_wire_protocol"] = json!(protocol);
            }
            if typ == "anthropic" {
                raw["max_tokens"] = json!(1024);
            }
            let instance = serde_json::from_value(raw.clone()).unwrap();
            let provider = create_provider_from_instance(&config, &instance, std::env::temp_dir())
                .await
                .unwrap();
            assert!(provider
                .chat_stream(&messages, &[], Some(1024), "same-alias")
                .await
                .is_err());
            let admit: crate::work_text::Admission = Arc::new(|| Box::pin(async { Ok(()) }));
            let result = crate::work_text::complete(
                &work,
                provider.as_ref(),
                crate::work_text::Request {
                    model: "same-alias",
                    messages: &messages,
                    input_cap: 4096,
                    output_cap: 1024,
                    remaining: std::time::Duration::from_secs(3),
                },
                admit,
            )
            .await;
            assert_eq!(result, crate::work_text::WorkTextReply::Unknown);
            raw["base_url"] = json!(format!("http://not-loopback.invalid:9562{base}"));
            let instance = serde_json::from_value(raw).unwrap();
            assert!(
                create_provider_from_instance(&config, &instance, std::env::temp_dir())
                    .await
                    .is_err()
            );
        }
        assert_eq!(gateway.received_requests().await.unwrap().len(), 8);
        assert!(proxy.received_requests().await.unwrap().is_empty());
        assert!(redirect.received_requests().await.unwrap().is_empty());
    }

    #[cfg(feature = "litellm-wire-types")]
    #[tokio::test]
    async fn provider_instances_use_wire_types_only_when_enabled() {
        use crate::provider::LLMRequestOptions;
        use bamboo_domain::{Message, ReasoningEffort};
        use serde_json::{json, Value};
        use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400).set_body_string("fixture request captured"))
            .expect(12)
            .mount(&server)
            .await;
        let options = LLMRequestOptions {
            reasoning_effort: Some(ReasoningEffort::Low),
            ..Default::default()
        };
        for (family, model) in [
            ("anthropic", "claude-haiku-4-5"),
            ("gemini", "gemini-3.5-flash"),
        ] {
            for is_gateway in [false, true] {
                for setting in [None, Some(false), Some(true)] {
                    let mut instance = json!({
                        "provider_type": if is_gateway { "bodhi" } else { family },
                        "target_provider": family,
                        "api_key": "fixture-key",
                        "base_url": server.uri()
                    });
                    if let Some(enabled) = setting {
                        instance[LITELLM_WIRE_TYPES_CONFIG_KEY] = json!(enabled);
                    }
                    let instance = serde_json::from_value(instance).unwrap();
                    let provider = create_provider_from_instance(
                        &Config::default(),
                        &instance,
                        Default::default(),
                    )
                    .await
                    .unwrap();
                    assert!(provider
                        .chat_stream_with_options(
                            &[Message::user("hello")],
                            &[],
                            Some(4000),
                            model,
                            Some(&options)
                        )
                        .await
                        .is_err());
                }
            }
        }
        let requests = server.received_requests().await.unwrap();
        for [baseline, explicitly_disabled, typed] in requests.as_chunks::<3>().0 {
            let baseline: Value = baseline.body_json().unwrap();
            let typed: Value = typed.body_json().unwrap();
            assert_eq!(baseline, explicitly_disabled.body_json::<Value>().unwrap());
            if typed.get("thinking").is_some() {
                assert_ne!(baseline["thinking"], typed["thinking"]);
                assert_eq!(
                    typed["thinking"],
                    json!({"type":"enabled","budget_tokens":1024})
                );
            } else {
                assert_eq!(
                    baseline["generationConfig"]["thinkingConfig"],
                    json!({"thinkingLevel":"LOW"})
                );
                assert_eq!(
                    typed["generationConfig"]["thinkingConfig"],
                    json!({"thinkingLevel":"low","includeThoughts":true})
                );
            }
        }
    }

    #[test]
    fn explicit_wire_types_opt_in_requires_the_build_feature() {
        let mut instance: ProviderInstanceConfig = serde_json::from_value(serde_json::json!({
            "provider_type": "anthropic",
            "api_key": "fixture-key",
            "litellm_wire_types": true
        }))
        .unwrap();
        assert!(validate_litellm_build_support(&instance, true).is_ok());
        assert!(matches!(
            validate_litellm_build_support(&instance, false),
            Err(LLMError::Api(message)) if message.contains("litellm-wire-types")
        ));
        instance.extra.insert(
            LITELLM_WIRE_TYPES_CONFIG_KEY.into(),
            serde_json::Value::Bool(false),
        );
        assert!(validate_litellm_build_support(&instance, false).is_ok());
        instance.extra.remove(LITELLM_WIRE_TYPES_CONFIG_KEY);
        assert!(validate_litellm_build_support(&instance, false).is_ok());
    }

    #[tokio::test]
    async fn retired_copilot_cannot_be_created_by_name_or_instance() {
        let config = config_with_provider("copilot", ProviderConfigs::default());

        assert!(create_provider(&config).await.is_err());
        assert!(validate_provider_config(&config).is_err());

        let instance = serde_json::from_value(serde_json::json!({
            "provider_type": "copilot",
            "api_key": "unused",
            "enabled": true
        }))
        .unwrap();
        assert!(
            create_provider_from_instance(&config, &instance, Default::default())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_create_openai_provider_without_config() {
        let config = config_with_provider("openai", ProviderConfigs::default());

        let result = create_provider(&config).await;
        assert!(result.is_err());
        match result {
            Err(LLMError::Auth(msg)) => {
                assert!(msg.contains("OpenAI configuration required"));
            }
            _ => panic!("Expected Auth error"),
        }
    }

    #[tokio::test]
    async fn test_create_openai_provider_with_empty_key() {
        let config = config_with_provider(
            "openai",
            ProviderConfigs {
                openai: Some(OpenAIConfig {
                    api_key: "".to_string(),
                    api_key_from_env: false,
                    api_key_encrypted: None,
                    credential_ref: None,
                    base_url: None,
                    model: None,
                    fast_model: None,
                    vision_model: None,
                    reasoning_effort: None,
                    responses_only_models: vec![],
                    request_overrides: None,
                    extra: Default::default(),
                }),
                ..ProviderConfigs::default()
            },
        );

        let result = create_provider(&config).await;
        assert!(result.is_err());
        match result {
            Err(LLMError::Auth(msg)) => {
                assert!(msg.contains("API key is required"));
            }
            _ => panic!("Expected Auth error"),
        }
    }

    #[tokio::test]
    async fn test_create_openai_provider_success() {
        let config = config_with_provider(
            "openai",
            ProviderConfigs {
                openai: Some(OpenAIConfig {
                    api_key: "sk-test123".to_string(),
                    api_key_from_env: false,
                    api_key_encrypted: None,
                    credential_ref: None,
                    base_url: Some("https://custom.openai.com/v1".to_string()),
                    model: Some("gpt-4o".to_string()),
                    fast_model: None,
                    vision_model: None,
                    reasoning_effort: None,
                    responses_only_models: vec![],
                    request_overrides: None,
                    extra: Default::default(),
                }),
                ..ProviderConfigs::default()
            },
        );

        let provider = create_provider(&config).await.unwrap();
        assert_eq!(
            provider.capability_loading_mode("gpt-4o", None).await,
            bamboo_domain::CapabilityLoadingMode::StickyFallback
        );
    }

    #[tokio::test]
    async fn sdk_factory_rejects_disabled_default_instance() {
        let mut config = config_with_provider("openai", ProviderConfigs::default());
        config.provider_instances.insert(
            "work".to_string(),
            serde_json::from_value(serde_json::json!({
                "provider_type": "openai",
                "api_key": "sk-instance",
                "enabled": false
            }))
            .unwrap(),
        );
        config.default_provider_instance = Some("work".to_string());

        let error = create_provider_with_dir(&config, std::env::temp_dir())
            .await
            .err()
            .expect("disabled instance should fail")
            .to_string();

        assert!(error.contains("disabled"));
    }

    #[tokio::test]
    async fn test_create_anthropic_provider_success() {
        let config = config_with_provider(
            "anthropic",
            ProviderConfigs {
                anthropic: Some(AnthropicConfig {
                    api_key: "sk-ant-test123".to_string(),
                    api_key_from_env: false,
                    api_key_encrypted: None,
                    credential_ref: None,
                    base_url: None,
                    model: Some("claude-3-5-sonnet-20241022".to_string()),
                    fast_model: None,
                    vision_model: None,
                    max_tokens: Some(4096),
                    reasoning_effort: None,
                    request_overrides: None,
                    thinking_replay_always: None,
                    extra: Default::default(),
                }),
                ..ProviderConfigs::default()
            },
        );

        let result = create_provider(&config).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_create_gemini_provider_success() {
        let config = config_with_provider(
            "gemini",
            ProviderConfigs {
                gemini: Some(GeminiConfig {
                    api_key: "AIza-test123".to_string(),
                    api_key_from_env: false,
                    api_key_encrypted: None,
                    credential_ref: None,
                    base_url: None,
                    model: Some("gemini-pro".to_string()),
                    fast_model: None,
                    vision_model: None,
                    reasoning_effort: None,
                    request_overrides: None,
                    extra: Default::default(),
                }),
                ..ProviderConfigs::default()
            },
        );

        let result = create_provider(&config).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn openai_tool_search_execution_requires_a_valid_explicit_instance_value() {
        for (execution, expected) in [
            (None, bamboo_domain::CapabilityLoadingMode::StickyFallback),
            (
                Some("invalid"),
                bamboo_domain::CapabilityLoadingMode::StickyFallback,
            ),
            (
                Some("client"),
                bamboo_domain::CapabilityLoadingMode::Progressive,
            ),
            (
                Some("server"),
                bamboo_domain::CapabilityLoadingMode::Progressive,
            ),
        ] {
            let mut value = serde_json::json!({
                "provider_type":"openai",
                "api_key":"sk-test",
                "base_url":"https://api.openai.com/v1",
                "responses_only_models":["gpt-5*"],
                "enabled":true
            });
            if let Some(execution) = execution {
                value["tool_search_execution"] = serde_json::json!(execution);
            }
            let instance: ProviderInstanceConfig = serde_json::from_value(value).unwrap();
            let provider =
                create_provider_from_instance(&Config::default(), &instance, std::env::temp_dir())
                    .await
                    .unwrap();
            assert_eq!(
                provider.capability_loading_mode("gpt-5.6", None).await,
                expected,
                "execution={execution:?}"
            );
        }
    }

    #[tokio::test]
    async fn openai_legacy_sticky_setting_keeps_on_demand_loading_and_native_precedence() {
        for (configured, expected) in [
            (None, bamboo_domain::CapabilityLoadingMode::StickyFallback),
            (
                Some(serde_json::json!(false)),
                bamboo_domain::CapabilityLoadingMode::StickyFallback,
            ),
            (
                Some(serde_json::json!("true")),
                bamboo_domain::CapabilityLoadingMode::StickyFallback,
            ),
            (
                Some(serde_json::Value::Null),
                bamboo_domain::CapabilityLoadingMode::StickyFallback,
            ),
            (
                Some(serde_json::json!(true)),
                bamboo_domain::CapabilityLoadingMode::StickyFallback,
            ),
        ] {
            let mut value = serde_json::json!({
                "provider_type":"openai",
                "api_key":"sk-test",
                "base_url":"https://api.openai.com/v1",
                "enabled":true
            });
            if let Some(configured) = configured {
                value["sticky_tool_loading"] = configured;
            }
            let instance: ProviderInstanceConfig = serde_json::from_value(value).unwrap();
            let provider =
                create_provider_from_instance(&Config::default(), &instance, std::env::temp_dir())
                    .await
                    .unwrap();
            assert_eq!(
                provider.capability_loading_mode("gpt-4o-mini", None).await,
                expected,
                "sticky_tool_loading={:?}",
                instance.extra.get("sticky_tool_loading")
            );
            assert_eq!(
                provider
                    .capability_loading_mode("gpt-4o-mini", Some("load_skill"))
                    .await,
                bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog
            );
        }

        let instance: ProviderInstanceConfig = serde_json::from_value(serde_json::json!({
            "provider_type":"openai",
            "api_key":"sk-test",
            "base_url":"https://api.openai.com/v1",
            "responses_only_models":["gpt-5*"],
            "tool_search_execution":"server",
            "sticky_tool_loading":true,
            "enabled":true
        }))
        .unwrap();
        let provider =
            create_provider_from_instance(&Config::default(), &instance, std::env::temp_dir())
                .await
                .unwrap();
        assert_eq!(
            provider.capability_loading_mode("gpt-5.6", None).await,
            bamboo_domain::CapabilityLoadingMode::Progressive
        );
    }

    #[tokio::test]
    async fn test_create_unknown_provider() {
        let config = config_with_provider("unknown", ProviderConfigs::default());

        let result = create_provider(&config).await;
        assert!(result.is_err());
        match result {
            Err(LLMError::Auth(msg)) => {
                assert!(msg.contains("Unknown provider"));
            }
            _ => panic!("Expected Auth error"),
        }
    }

    #[test]
    fn test_validate_openai_config_missing() {
        let config = config_with_provider("openai", ProviderConfigs::default());

        let result = validate_provider_config(&config);
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_instance_default_without_legacy_provider_config() {
        let mut config = config_with_provider("anthropic", ProviderConfigs::default());
        config.provider_instances.insert(
            "work".to_string(),
            serde_json::from_value(serde_json::json!({
                "provider_type": "openai",
                "api_key": "sk-instance",
                "enabled": true
            }))
            .unwrap(),
        );
        config.default_provider_instance = Some("work".to_string());

        assert!(validate_provider_config(&config).is_ok());
    }

    #[test]
    fn test_validate_legacy_default_alongside_explicit_instances() {
        let mut config = config_with_provider(
            "anthropic",
            ProviderConfigs {
                openai: Some(OpenAIConfig {
                    api_key: "sk-legacy".to_string(),
                    ..OpenAIConfig::default()
                }),
                ..ProviderConfigs::default()
            },
        );
        config.provider_instances.insert(
            "work".to_string(),
            serde_json::from_value(serde_json::json!({
                "provider_type": "gemini",
                "enabled": true
            }))
            .unwrap(),
        );
        config.default_provider_instance = Some("openai".to_string());

        assert!(validate_provider_config(&config).is_ok());
    }

    #[test]
    fn test_validate_instance_default_requires_existing_enabled_instance() {
        let mut missing = config_with_provider("gemini", ProviderConfigs::default());
        missing.default_provider_instance = Some("missing".to_string());
        let error = validate_provider_config(&missing).unwrap_err().to_string();
        assert!(error.contains("Default provider instance 'missing' configuration required"));

        let mut disabled = config_with_provider("gemini", ProviderConfigs::default());
        disabled.provider_instances.insert(
            "work".to_string(),
            serde_json::from_value(serde_json::json!({
                "provider_type": "gemini",
                "enabled": false
            }))
            .unwrap(),
        );
        disabled.default_provider_instance = Some("work".to_string());
        let error = validate_provider_config(&disabled).unwrap_err().to_string();
        assert!(error.contains("Default provider instance 'work' is disabled"));
    }
}
