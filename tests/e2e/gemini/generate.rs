use super::*;

#[actix_web::test]
async fn test_gemini_list_models_endpoint() {
    let provider = RecordingProvider::new(MODEL);
    let state = create_gemini_state(&provider, false).await;
    let body = request_json(
        state,
        test::TestRequest::get().uri("/gemini/v1beta/models"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(body["models"][0]["name"], format!("models/{MODEL}"));
    assert_eq!(
        body["models"][0]["supportedGenerationMethods"],
        json!(["generateContent", "streamGenerateContent"])
    );
}

#[actix_web::test]
async fn test_gemini_generate_content_endpoint_exists() {
    let call = generate(
        json!({
            "contents": [
                {
                    "role": "user",
                    "parts": [{ "text": "Hello" }]
                }
            ]
        }),
        MODEL,
        false,
    )
    .await;
    assert_eq!(call.messages[0].content, "Hello");
}

#[actix_web::test]
async fn test_gemini_generate_content_requires_json_body() {
    rejects_missing_body("/gemini/v1beta/models/gemini-2.0-flash-exp:generateContent").await;
}

#[actix_web::test]
async fn test_gemini_generate_content_with_system_instruction() {
    let payload = json!({
        "contents": [
            {
                "role": "user",
                "parts": [{ "text": "Hello" }]
            }
        ],
        "systemInstruction": {
            "parts": [{ "text": "You are a helpful assistant" }]
        }
    });
    assert_system_instruction(payload, false).await;
}

async fn assert_system_instruction(payload: Value, stream: bool) {
    let call = generate(payload, MODEL, stream).await;
    assert_eq!(call.messages[0].role, Role::System);
    assert_eq!(call.messages[0].content, "You are a helpful assistant");
    assert_eq!(call.messages[1].content, "Hello");
}

fn explicit_system_instruction() -> Value {
    json!({
        "contents": [{"role":"user","parts":[{"text":"Hello"}]}],
        "systemInstruction": {"role":"system","parts":[{"text":"You are a helpful assistant"}]}
    })
}

#[actix_web::test]
async fn gemini_explicit_system_instruction_is_forwarded() {
    assert_system_instruction(explicit_system_instruction(), false).await;
}

#[actix_web::test]
async fn gemini_stream_explicit_system_instruction_is_forwarded() {
    assert_system_instruction(explicit_system_instruction(), true).await;
}

#[actix_web::test]
async fn gemini_stream_system_instruction_without_role() {
    let mut payload = explicit_system_instruction();
    payload["systemInstruction"]
        .as_object_mut()
        .unwrap()
        .remove("role");
    assert_system_instruction(payload, true).await;
}

#[actix_web::test]
async fn test_gemini_generate_content_with_tools() {
    let call = generate(
        json!({
            "contents": [
                {
                    "role": "user",
                    "parts": [{ "text": "What is the weather?" }]
                }
            ],
            "tools": [
                {
                    "functionDeclarations": [
                        {
                            "name": "get_weather",
                            "description": "Get the current weather",
                            "parameters": {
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
                }
            ]
        }),
        MODEL,
        false,
    )
    .await;
    assert_eq!(call.tools, ["get_weather"]);
    assert_eq!(call.messages[0].content, "What is the weather?");
}

#[actix_web::test]
async fn test_gemini_generate_content_with_multiple_parts() {
    let call = generate(
        json!({
            "contents": [
                {
                    "role": "user",
                    "parts": [
                        { "text": "First part" },
                        { "text": "Second part" }
                    ]
                }
            ]
        }),
        MODEL,
        false,
    )
    .await;
    assert_eq!(call.messages[0].content, "First partSecond part");
}

#[actix_web::test]
async fn test_gemini_generate_content_with_conversation_history() {
    let call = generate(
        json!({
            "contents": [
                {
                    "role": "user",
                    "parts": [{ "text": "What is the capital of France?" }]
                },
                {
                    "role": "model",
                    "parts": [{ "text": "The capital of France is Paris." }]
                },
                {
                    "role": "user",
                    "parts": [{ "text": "What about Germany?" }]
                }
            ]
        }),
        MODEL,
        false,
    )
    .await;
    let [one, two, three] = call.messages.as_slice() else {
        panic!("missing conversation turns")
    };
    assert_eq!(
        (&one.role, one.content.as_str()),
        (&Role::User, "What is the capital of France?")
    );
    assert_eq!(
        (&two.role, two.content.as_str()),
        (&Role::Assistant, "The capital of France is Paris.")
    );
    assert_eq!(
        (&three.role, three.content.as_str()),
        (&Role::User, "What about Germany?")
    );
}

#[actix_web::test]
async fn test_gemini_generate_content_with_different_models() {
    let payload = json!({
        "contents": [
            {
                "role": "user",
                "parts": [{ "text": "Test" }]
            }
        ]
    });
    assert_eq!(
        generate(payload.clone(), MODEL, false).await.messages[0].content,
        "Test"
    );
    let provider = RecordingProvider::new(MODEL);
    let state = create_gemini_state(&provider, false).await;
    for model in ["gemini-1.5-pro", "gemini-1.5-flash"] {
        let uri = format!("/gemini/v1beta/models/{model}:generateContent");
        let body = request_json(
            state.clone(),
            test::TestRequest::post().uri(&uri).set_json(&payload),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("No Gemini model mapping"));
    }
    assert!(provider.calls().is_empty());
}

#[actix_web::test]
async fn test_gemini_generate_content_with_function_response() {
    assert_function_exchange(false).await;
}
#[actix_web::test]
async fn gemini_stream_function_response_matches_call() {
    assert_function_exchange(true).await;
}
async fn assert_function_exchange(stream: bool) {
    let call = generate(
        json!({
            "contents": [
                {
                    "role": "user",
                    "parts": [{ "text": "What is the weather in San Francisco?" }]
                },
                {
                    "role": "model",
                    "parts": [
                        {
                            "functionCall": {
                                "name": "get_weather",
                                "args": {
                                    "location": "San Francisco"
                                }
                            }
                        }
                    ]
                },
                {
                    "role": "user",
                    "parts": [
                        {
                            "functionResponse": {
                                "name": "get_weather",
                                "response": {
                                    "temperature": "72F",
                                    "condition": "Sunny"
                                }
                            }
                        }
                    ]
                }
            ]
        }),
        MODEL,
        stream,
    )
    .await;
    let [_, assistant, tool] = call.messages.as_slice() else {
        panic!("missing function exchange")
    };
    let invoked = &assistant.tool_calls.as_ref().unwrap()[0];
    assert_eq!(invoked.function.name, "get_weather");
    assert_eq!(tool.role, Role::Tool);
    assert_eq!(tool.tool_call_id.as_deref(), Some(invoked.id.as_str()));
    assert_eq!(
        serde_json::from_str::<Value>(&tool.content).unwrap(),
        json!({"temperature":"72F","condition":"Sunny"})
    );
}

#[actix_web::test]
async fn mismatched_function_response_is_rejected_before_provider_dispatch() {
    let provider = RecordingProvider::new(MODEL);
    let state = create_gemini_state(&provider, false).await;
    let body = json!({"contents":[
        {"role":"model","parts":[{"functionCall":{"name":"lookup","id":"a","args":{}}}]},
        {"role":"user","parts":[{"functionResponse":{"name":"lookup","id":"b","response":{}}}]}
    ]});
    for (model, method) in [
        (MODEL, "generateContent"),
        (MODEL, "streamGenerateContent"),
        ("unmapped", "generateContent"),
        ("unmapped", "streamGenerateContent"),
    ] {
        let uri = format!("/gemini/v1beta/models/{model}:{method}");
        let error = request_json(
            state.clone(),
            test::TestRequest::post().uri(&uri).set_json(&body),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("unmatched functionResponse"));
    }
    assert!(provider.calls().is_empty());
}

#[actix_web::test]
async fn generated_function_call_keeps_its_id_on_both_transports() {
    use bamboo_agent_core::tools::{FunctionCall, ToolCall};
    let mut provider = RecordingProvider::new(MODEL);
    provider.reply = bamboo_llm::LLMChunk::ToolCalls(vec![ToolCall {
        id: "call-42".into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "lookup".into(),
            arguments: r#"{"q":"rust"}"#.into(),
        },
    }]);
    let state = create_gemini_state(&provider, false).await;
    for (method, stream) in [("generateContent", false), ("streamGenerateContent", true)] {
        let uri = format!("/gemini/v1beta/models/{MODEL}:{method}");
        let req = test::TestRequest::post().uri(&uri).set_json(json!({
            "contents":[{"role":"user","parts":[{"text":"Find rust"}]}]
        }));
        let frames = provider_response(state.clone(), req, stream).await;
        assert_eq!(
            frames[0]["candidates"][0]["content"]["parts"][0]["functionCall"],
            json!({"name":"lookup","id":"call-42","args":{"q":"rust"}})
        );
    }
    assert_eq!(provider.calls().len(), 2);
}
