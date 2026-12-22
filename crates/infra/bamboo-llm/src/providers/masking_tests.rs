//! Exercise the actual provider constructors and last serialized HTTP bodies.
use crate::{
    provider::ResponsesRequestOptions, provider_factory::create_provider_from_instance, Config,
    LLMRequestOptions,
};
use bamboo_config::{KeywordEntry, KeywordMaskingConfig};
use bamboo_domain::Message;
use serde_json::{json, Value};
use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn manual_preview_matches_final_provider_text_without_touching_identifiers() {
    let sample = "demo 青熊示例!";
    let mut config = Config::default();
    // Avoid system proxy discovery. The provider builder always excludes
    // loopback from explicit proxies.
    config.http_proxy = "http://127.0.0.1:9".into();
    config.keyword_masking = KeywordMaskingConfig {
        entries: vec![
            KeywordEntry::regex(r"\p{Han}+"),
            KeywordEntry::exact("fixture"),
        ],
    };
    let preview = config.keyword_masking.preview_masking(sample).unwrap();
    assert_eq!(preview.text, "demo [MASKED]!");
    for (kind, responses, path, pointer, auth) in [
        (
            "openai",
            false,
            "/chat/completions",
            "/messages/0/content",
            "authorization",
        ),
        (
            "openai",
            true,
            "/responses",
            "/input/0/content",
            "authorization",
        ),
        (
            "anthropic",
            false,
            "/messages",
            "/messages/0/content",
            "x-api-key",
        ),
        (
            "gemini",
            false,
            "/models/fixture-model:streamGenerateContent",
            "/contents/0/parts",
            "x-goog-api-key",
        ),
    ] {
        let server = MockServer::start().await;
        let mut options = LLMRequestOptions::default();
        if responses {
            // Force a full-body rebuild after rejection of a stale continuation.
            options.responses = Some(ResponsesRequestOptions {
                previous_response_id: Some("resp_stale".into()),
                store: Some(false),
                ..Default::default()
            });
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                    "error": {"code":"previous_response_not_found", "param":"previous_response_id",
                              "message":"Previous response with id 'resp_stale' not found."}
                })))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400).set_body_string("fixture response"))
            .expect(1)
            .mount(&server)
            .await;
        let instance = serde_json::from_value(json!({
            "provider_type": kind, "enabled": true, "api_key": "fixture-key",
            "base_url": server.uri(),
            "responses_only_models": if responses { vec!["fixture-model"] } else { vec![] },
        }))
        .unwrap();
        let provider = create_provider_from_instance(&config, &instance, std::env::temp_dir())
            .await
            .unwrap();
        assert!(provider
            .chat_stream_with_options(
                &[Message::user(sample)],
                &[],
                Some(64),
                "fixture-model",
                Some(&options)
            )
            .await
            .is_err());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), if responses { 2 } else { 1 });
        for (attempt, request) in requests.iter().enumerate() {
            assert_eq!(request.url.path(), path);
            assert_eq!(
                request.headers[auth],
                if kind == "openai" {
                    "Bearer fixture-key"
                } else {
                    "fixture-key"
                }
            );
            let body: Value = request.body_json().unwrap();
            if responses && attempt == 0 {
                assert_eq!(body["previous_response_id"], "resp_stale");
            } else {
                assert!(body.get("previous_response_id").is_none());
            }
            if kind != "gemini" {
                assert_eq!(body["model"], "fixture-model");
            }
            let content = body.pointer(pointer).expect("user input");
            let text = content
                .as_str()
                .or_else(|| content.pointer("/0/text").and_then(Value::as_str));
            assert_eq!(text, Some(preview.text.as_str()), "{path}");
            assert!(!body.to_string().contains("青熊示例"));
        }
    }
}
