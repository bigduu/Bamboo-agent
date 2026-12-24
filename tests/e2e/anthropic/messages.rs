use super::*;

const PATH: &str = "/anthropic/v1/messages";

async fn message(payload: Value) -> RecordedChatCall {
    let provider = RecordingProvider::new(MODEL);
    let state = create_anthropic_state(&provider, false).await;
    let stream = payload["stream"] == true;
    let frames = provider_response(
        state,
        test::TestRequest::post().uri(PATH).set_json(&payload),
        stream,
    )
    .await;
    if stream {
        assert_eq!(frames[0]["type"], "message_start");
        assert_eq!(frames[0]["message"]["model"], MODEL);
        let text: String = frames
            .iter()
            .filter(|f| f["type"] == "content_block_delta")
            .map(|f| f["delta"]["text"].as_str().unwrap())
            .collect();
        assert_eq!(text, "ok");
        assert_eq!(frames.last().unwrap()["type"], "message_stop");
    } else {
        let body = &frames[0];
        assert_eq!(body["type"], "message");
        assert_eq!(body["role"], "assistant");
        assert_eq!(body["content"][0]["text"], "ok");
        assert_eq!(body["model"], MODEL);
        assert_eq!(body["stop_reason"], "end_turn");
    }
    let [call]: [RecordedChatCall; 1] = provider
        .calls()
        .try_into()
        .expect("exactly one Anthropic call");
    assert_eq!(call.model, MODEL);
    assert_eq!(
        call.max_output_tokens.map(u64::from),
        payload["max_tokens"].as_u64()
    );
    call
}

#[actix_web::test]
async fn test_anthropic_messages_endpoint_exists() {
    let call = message(json!({
        "model": "claude-3-5-sonnet-20241022",
        "messages": [
            {
                "role": "user",
                "content": "Hello"
            }
        ],
        "max_tokens": 1024
    }))
    .await;
    let user = call.messages.last().unwrap();
    assert_eq!(user.role, Role::User);
    assert_eq!(user.content, "Hello");
}

#[actix_web::test]
async fn test_anthropic_messages_requires_json_body() {
    rejects_missing_body(PATH).await;
}

#[actix_web::test]
async fn test_anthropic_messages_accepts_all_fields() {
    let call = message(json!({
        "model": "claude-3-5-sonnet-20241022",
        "messages": [
            {
                "role": "user",
                "content": "Test message"
            }
        ],
        "system": "You are a helpful assistant",
        "max_tokens": 2048,
        "temperature": 0.7,
        "top_p": 0.9,
        "top_k": 50,
        "stop_sequences": ["STOP"],
        "stream": false
    }))
    .await;
    assert_eq!(call.messages[0].role, Role::System);
    assert_eq!(call.messages[0].content, "You are a helpful assistant");
    let user = call.messages.last().unwrap();
    assert_eq!(user.role, Role::User);
    assert_eq!(user.content, "Test message");
}

#[actix_web::test]
async fn test_anthropic_messages_with_tools() {
    let call = message(json!({
        "model": "claude-3-5-sonnet-20241022",
        "messages": [
            {
                "role": "user",
                "content": "What is the weather?"
            }
        ],
        "max_tokens": 1024,
        "tools": [
            {
                "name": "get_weather",
                "description": "Get the current weather",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "location": {
                            "type": "string",
                            "description": "City name"
                        }
                    },
                    "required": ["location"]
                }
            }
        ]
    }))
    .await;
    assert_eq!(call.tools, ["get_weather"]);
    let user = call.messages.last().unwrap();
    assert_eq!(user.role, Role::User);
    assert_eq!(user.content, "What is the weather?");
}

#[actix_web::test]
async fn test_anthropic_messages_with_system_blocks() {
    let call = message(json!({
        "model": "claude-3-5-sonnet-20241022",
        "messages": [
            {
                "role": "user",
                "content": "Hello"
            }
        ],
        "system": [
            {
                "type": "text",
                "text": "You are a helpful assistant"
            }
        ],
        "max_tokens": 1024
    }))
    .await;
    assert_eq!(call.messages[0].role, Role::System);
    assert_eq!(call.messages[0].content, "You are a helpful assistant");
    let user = call.messages.last().unwrap();
    assert_eq!(user.role, Role::User);
    assert_eq!(user.content, "Hello");
}

#[actix_web::test]
async fn test_anthropic_messages_with_streaming() {
    let call = message(json!({
        "model": "claude-3-5-sonnet-20241022",
        "messages": [
            {
                "role": "user",
                "content": "Hello"
            }
        ],
        "max_tokens": 1024,
        "stream": true
    }))
    .await;
    let user = call.messages.last().unwrap();
    assert_eq!(user.role, Role::User);
    assert_eq!(user.content, "Hello");
}

#[actix_web::test]
async fn test_anthropic_messages_with_content_blocks() {
    let call = message(json!({
        "model": "claude-3-5-sonnet-20241022",
        "messages": [
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "Hello"
                    }
                ]
            }
        ],
        "max_tokens": 1024
    }))
    .await;
    let user = call.messages.last().unwrap();
    assert_eq!(user.role, Role::User);
    assert_eq!(user.content, "Hello");
}

#[actix_web::test]
async fn test_anthropic_messages_with_tool_result() {
    let call = message(json!({
        "model": "claude-3-5-sonnet-20241022",
        "messages": [
            {
                "role": "user",
                "content": "What is the weather?"
            },
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "toolu_123",
                        "name": "get_weather",
                        "input": {"location": "San Francisco"}
                    }
                ]
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_123",
                        "content": "The weather is sunny"
                    }
                ]
            }
        ],
        "max_tokens": 1024
    }))
    .await;
    let [user, assistant, tool] = call.messages.as_slice() else {
        panic!("missing tool exchange")
    };
    assert_eq!(user.content, "What is the weather?");
    assert_eq!(assistant.role, Role::Assistant);
    let invoked = &assistant.tool_calls.as_ref().unwrap()[0];
    assert_eq!(invoked.function.name, "get_weather");
    assert_eq!(invoked.id, "toolu_123");
    assert_eq!(tool.role, Role::Tool);
    assert_eq!(tool.tool_call_id.as_deref(), Some(invoked.id.as_str()));
    assert_eq!(tool.content, "The weather is sunny");
}
