use super::*;
use crate::e2e::common::{RecordedChatCall, RecordingProvider};
use actix_web::http::{header::CONTENT_TYPE, StatusCode};
use serde_json::Value;

async fn completion(payload: Option<Value>, expected: StatusCode) -> Vec<RecordedChatCall> {
    let state = crate::e2e::common::create_test_app().await;
    let provider = RecordingProvider::new("gpt-4");
    {
        let mut config = state.config.write().await;
        config.features.provider_model_ref = false;
        config.hooks.image_fallback.enabled = false;
    }
    *state.provider.write().await = std::sync::Arc::new(provider.clone());
    let app = test::init_service(
        App::new()
            .app_data(state)
            .configure(bamboo_agent::server::configure_routes),
    )
    .await;

    let req = test::TestRequest::post().uri("/openai/v1/chat/completions");
    let req = match &payload {
        Some(body) => req.set_json(body),
        None => req,
    };
    let resp = test::call_service(&app, req.to_request()).await;
    assert_eq!(resp.status(), expected);
    if expected == StatusCode::OK {
        let request = payload.as_ref().unwrap();
        if request["stream"] == true {
            assert!(resp
                .headers()
                .get(CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("text/event-stream"));
            let bytes = test::read_body(resp).await;
            let body = std::str::from_utf8(&bytes).unwrap();
            let mut frames = body
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .collect::<Vec<_>>();
            assert_eq!(frames.pop(), Some("[DONE]"));
            let mut text = String::new();
            for frame in frames {
                let event: Value = serde_json::from_str(frame).unwrap();
                assert!(event.get("error").is_none(), "{event}");
                if let Some(delta) = event["choices"][0]["delta"]["content"].as_str() {
                    text.push_str(delta);
                }
            }
            assert_eq!(text, "ok");
        } else {
            let body: Value = test::read_body_json(resp).await;
            assert_eq!(body["model"], request["model"]);
            assert_eq!(body["choices"][0]["message"]["content"], "ok");
        }
        let calls = provider.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].model, request["model"].as_str().unwrap());
        calls
    } else {
        assert!(
            provider.calls().is_empty(),
            "invalid request reached provider"
        );
        if payload
            .as_ref()
            .is_some_and(|body| body["model"] == "default")
        {
            let body: Value = test::read_body_json(resp).await;
            assert!(body["error"]["message"]
                .as_str()
                .unwrap()
                .contains("model is required"));
        }
        Vec::new()
    }
}

#[actix_web::test]
async fn test_chat_completions_endpoint() {
    let calls = completion(
        Some(json!({
            "model": "gpt-4",
            "messages": [
                {
                    "role": "user",
                    "content": "Hello"
                }
            ]
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(calls[0].messages[0].content, "Hello");
}

#[actix_web::test]
async fn test_chat_completions_with_valid_request() {
    let calls = completion(
        Some(json!({
            "model": "gpt-4",
            "messages": [
                {
                    "role": "system",
                    "content": "You are a helpful assistant."
                },
                {
                    "role": "user",
                    "content": "What is the capital of France?"
                }
            ],
            "temperature": 0.7,
            "max_tokens": 100
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(calls[0].max_output_tokens, Some(100));
}

#[actix_web::test]
async fn test_chat_completions_with_stream() {
    let calls = completion(
        Some(json!({
            "model": "gpt-4",
            "messages": [
                {
                    "role": "user",
                    "content": "Tell me a story"
                }
            ],
            "stream": true
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(calls[0].messages[0].content, "Tell me a story");
}

#[actix_web::test]
async fn test_chat_completions_requires_json_body() {
    completion(None, StatusCode::UNSUPPORTED_MEDIA_TYPE).await;
}

#[actix_web::test]
async fn test_chat_completions_with_tools() {
    let calls = completion(
        Some(json!({
            "model": "gpt-4",
            "messages": [
                {
                    "role": "user",
                    "content": "What is the weather in Tokyo?"
                }
            ],
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "get_weather",
                        "description": "Get the current weather for a location",
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "location": {
                                    "type": "string",
                                    "description": "The city and country"
                                }
                            },
                            "required": ["location"]
                        }
                    }
                }
            ]
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(calls[0].tools, ["get_weather"]);
}

#[actix_web::test]
async fn test_chat_completions_missing_required_fields() {
    completion(
        Some(json!({
            "messages": [
                {
                    "role": "user",
                    "content": "Hello"
                }
            ]
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    completion(
        Some(json!({
            "model": "gpt-4"
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
}

#[actix_web::test]
async fn test_chat_completions_with_empty_messages() {
    let calls = completion(
        Some(json!({
            "model": "gpt-4",
            "messages": []
        })),
        StatusCode::OK,
    )
    .await;
    assert!(calls[0].messages.is_empty());
}

#[actix_web::test]
async fn test_chat_completions_with_different_roles() {
    let calls = completion(
        Some(json!({
            "model": "gpt-4",
            "messages": [
                {
                    "role": "system",
                    "content": "You are a helpful assistant."
                },
                {
                    "role": "user",
                    "content": "Hello"
                },
                {
                    "role": "assistant",
                    "content": "Hi there!"
                },
                {
                    "role": "user",
                    "content": "How are you?"
                }
            ]
        })),
        StatusCode::OK,
    )
    .await;
    use bamboo_agent::agent::Role;
    assert_eq!(
        calls[0]
            .messages
            .iter()
            .map(|m| &m.role)
            .collect::<Vec<_>>(),
        [&Role::System, &Role::User, &Role::Assistant, &Role::User]
    );
}

#[actix_web::test]
async fn test_chat_completions_with_multimodal_content() {
    let calls = completion(
        Some(json!({
            "model": "gpt-4-vision-preview",
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "text",
                            "text": "What's in this image?"
                        },
                        {
                            "type": "image_url",
                            "image_url": {
                                "url": "https://example.com/image.jpg"
                            }
                        }
                    ]
                }
            ]
        })),
        StatusCode::OK,
    )
    .await;
    assert!(calls[0].messages[0].content_parts.as_ref().unwrap().iter().any(|part| matches!(part, bamboo_domain::MessagePart::ImageUrl {image_url} if image_url.url == "https://example.com/image.jpg")));
}

#[actix_web::test]
async fn test_chat_completions_with_default_model() {
    completion(
        Some(json!({
            "model": "default",
            "messages": [
                {
                    "role": "user",
                    "content": "Hello"
                }
            ]
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
}
