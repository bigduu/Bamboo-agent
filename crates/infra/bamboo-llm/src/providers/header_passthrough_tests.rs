use super::{AnthropicProvider, BodhiProvider, GeminiProvider, OpenAIProvider};
use crate::{provider_factory::create_provider_from_instance, Config, LLMProvider};
use bamboo_domain::Message;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn provider_factory_uses_the_same_header_precedence_for_every_http_format() {
    for (provider_type, target, endpoint, url, auth_name, auth_value) in [
        (
            "openai",
            "openai",
            "chat_completions",
            "/chat/completions",
            "authorization",
            "Bearer fixture-key",
        ),
        (
            "openai",
            "openai",
            "responses",
            "/responses",
            "authorization",
            "Bearer fixture-key",
        ),
        (
            "anthropic",
            "anthropic",
            "messages",
            "/messages",
            "x-api-key",
            "fixture-key",
        ),
        (
            "gemini",
            "gemini",
            "stream_generate_content",
            "/models/fixture-model:streamGenerateContent",
            "x-goog-api-key",
            "fixture-key",
        ),
        (
            "bodhi",
            "openai",
            "chat_completions",
            "/proxy/openai/v1/chat/completions",
            "authorization",
            "Bearer fixture-key",
        ),
        (
            "bodhi",
            "anthropic",
            "messages",
            "/proxy/anthropic/v1/messages",
            "authorization",
            "Bearer fixture-key",
        ),
        (
            "bodhi",
            "gemini",
            "stream_generate_content",
            "/proxy/gemini/v1beta/models/fixture-model:streamGenerateContent",
            "authorization",
            "Bearer fixture-key",
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(url))
            .respond_with(ResponseTemplate::new(400).set_body_string("fixture response"))
            .expect(1)
            .mount(&server)
            .await;
        let instance = serde_json::from_value(json!({
            "provider_type": provider_type,
            "target_provider": target,
            "api_key": "fixture-key",
            "base_url": server.uri(),
            "enabled": true,
            "responses_only_models": if endpoint == "responses" { vec!["fixture-model"] } else { vec![] },
            "request_overrides": {
                "common": { "headers": { "User-Agent": "Fixture/1.0", "X-Gateway-Trace": "common" } },
                "endpoints": { (endpoint): { "headers": { "x-gateway-trace": "endpoint" } } },
                "rules": [{ "model_pattern": "fixture-model", "endpoint": endpoint,
                    "scope": { "headers": { "user-agent": "Fixture/2.0" } } }]
            }
        })).unwrap();
        let provider =
            create_provider_from_instance(&Config::default(), &instance, std::env::temp_dir())
                .await
                .unwrap();
        let result = provider
            .chat_stream(&[Message::user("hello")], &[], Some(64), "fixture-model")
            .await;
        assert!(result.is_err(), "{provider_type} {endpoint}");
        let requests = server.received_requests().await.unwrap();
        let [request] = requests.as_slice() else {
            panic!("{provider_type} {endpoint} should send one request");
        };
        assert_eq!(request.url.path(), url, "{provider_type} {endpoint}");
        assert_eq!(request.headers["user-agent"], "Fixture/2.0");
        assert_eq!(request.headers["x-gateway-trace"], "endpoint");
        assert_eq!(request.headers[auth_name], auth_value);
    }
}

#[tokio::test]
async fn direct_provider_constructors_send_the_default_user_agent() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .expect(4)
        .mount(&server)
        .await;
    let providers: [Box<dyn LLMProvider>; 4] = [
        Box::new(OpenAIProvider::new("fixture-key").with_base_url(server.uri())),
        Box::new(AnthropicProvider::new("fixture-key").with_base_url(server.uri())),
        Box::new(GeminiProvider::new("fixture-key").with_base_url(server.uri())),
        Box::new(BodhiProvider::new("fixture-key").with_base_url(server.uri())),
    ];
    for provider in providers {
        provider.list_models().await.unwrap();
    }
    for request in server.received_requests().await.unwrap() {
        assert_eq!(
            request.headers["user-agent"],
            concat!("Bamboo/", env!("CARGO_PKG_VERSION"))
        );
    }
}

#[tokio::test]
async fn discovery_uses_the_same_route_for_ids_and_metadata_but_only_caches_metadata() {
    use wiremock::matchers::header;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for (target, endpoint, auth, key, output) in [
        (
            "openai",
            "chat_completions",
            "authorization",
            "Bearer fixture",
            None,
        ),
        ("anthropic", "messages", "x-api-key", "fixture", Some(511)),
        (
            "gemini",
            "stream_generate_content",
            "x-goog-api-key",
            "fixture",
            Some(777),
        ),
    ] {
        for proxy in [false, true] {
            let server = MockServer::start().await;
            let route = if proxy {
                format!("/proxy/{target}/v1/models")
            } else {
                "/models".to_string()
            };
            let (auth, key) = if proxy {
                ("authorization", "Bearer gateway")
            } else {
                (auth, key)
            };
            Mock::given(method("GET"))
                .and(path(route))
                .and(header(auth, key))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[
                    {"id":"same","max_context_tokens":8192,"max_tokens":511,"outputTokenLimit":777},
                    {"id":"other","max_context_tokens":8192,"max_tokens":512,"outputTokenLimit":778}
                ]})))
                .expect(3)
                .mount(&server)
                .await;
            let overrides=Some(serde_json::from_value(json!({"rules":[{
                "model_pattern":"other","endpoint":endpoint,"scope":{"headers":{"X-Account":"generation"}}
            }]})).unwrap());
            let url = format!("{}///", server.uri());
            let provider: Box<dyn LLMProvider> = if proxy {
                Box::new(
                    BodhiProvider::new("gateway")
                        .with_base_url(url)
                        .with_target_provider(target)
                        .with_request_overrides(overrides)
                        .with_client(client.clone()),
                )
            } else {
                match target {
                    "anthropic" => Box::new(
                        AnthropicProvider::new("fixture")
                            .with_base_url(url)
                            .with_request_overrides(overrides)
                            .with_client(client.clone()),
                    ),
                    "gemini" => Box::new(
                        GeminiProvider::new("fixture")
                            .with_base_url(url)
                            .with_request_overrides(overrides)
                            .with_client(client.clone()),
                    ),
                    _ => Box::new(
                        OpenAIProvider::new("fixture")
                            .with_base_url(url)
                            .with_request_overrides(overrides)
                            .with_client(client.clone()),
                    ),
                }
            };
            for _ in 0..2 {
                assert_eq!(provider.list_models().await.unwrap(), ["same", "other"]);
                let models = provider.list_model_info().await.unwrap();
                assert_eq!(models[0].max_context_tokens, Some(8192));
                assert_eq!(models[0].max_output_tokens, output);
                assert_eq!(
                    models[1],
                    crate::provider::ProviderModelInfo::from_id("other")
                );
            }
        }
    }
}

#[tokio::test]
async fn malformed_gateway_auth_never_becomes_an_empty_legacy_catalog() {
    let server = MockServer::start().await;
    let provider = BodhiProvider::new("bad\nkey").with_base_url(server.uri());
    assert!(matches!(
        provider.list_models().await,
        Err(crate::provider::LLMError::Auth(_))
    ));
    assert!(matches!(
        provider.list_model_info().await,
        Err(crate::provider::LLMError::Auth(_))
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn catalog_limits_follow_the_generation_route_of_each_openai_model() {
    use bamboo_config::OpenAiWireProtocol::{ChatCompletions, Legacy, Responses};
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/models"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[
            {"id":"response-model","max_context_tokens":16384},
            {"id":"other","max_context_tokens":8192}
        ]})))
        .expect(6)
        .mount(&server)
        .await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for (protocol, scope, keep) in [
        (Legacy, "chat_completions", [true, false]),
        (Legacy, "responses", [false, false]),
        (ChatCompletions, "chat_completions", [false, false]),
        (ChatCompletions, "responses", [true, true]),
        (Responses, "chat_completions", [true, true]),
        (Responses, "responses", [false, false]),
    ] {
        let rules = serde_json::from_value(
            json!({"endpoints":{(scope):{"headers":{"X-Account":"alternate"}}}}),
        )
        .unwrap();
        let provider = OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(client.clone())
            .with_responses_only_models(vec!["response-model".into()])
            .with_pinned_inference_protocol(protocol, client.clone())
            .with_request_overrides(Some(rules));
        let models = provider.list_model_info().await.unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(
            [models[0].max_context_tokens, models[1].max_context_tokens],
            [keep[0].then_some(16384), keep[1].then_some(8192)]
        );
    }
}
