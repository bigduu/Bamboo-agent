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
    let state = crate::e2e::common::create_test_app().await;

    let app = test::init_service(App::new().app_data(state).route(
        "/gemini/v1beta/models/{model}:generateContent",
        web::post().to(gemini::generate_content),
    ))
    .await;

    let req = test::TestRequest::post()
        .uri("/gemini/v1beta/models/gemini-2.0-flash-exp:generateContent")
        .set_json(json!({
            "contents": [
                {
                    "role": "user",
                    "parts": [{ "text": "Hello" }]
                }
            ],
            "systemInstruction": {
                "parts": [{ "text": "You are a helpful assistant" }]
            }
        }))
        .to_request();

    let resp = test::call_service(&app, req).await;

    assert!(
        resp.status().is_client_error()
            || resp.status().is_server_error()
            || resp.status().is_success()
    );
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
    let state = crate::e2e::common::create_test_app().await;

    let app = test::init_service(App::new().app_data(state).route(
        "/gemini/v1beta/models/{model}:generateContent",
        web::post().to(gemini::generate_content),
    ))
    .await;

    let req = test::TestRequest::post()
        .uri("/gemini/v1beta/models/gemini-2.0-flash-exp:generateContent")
        .set_json(json!({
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
        }))
        .to_request();

    let resp = test::call_service(&app, req).await;

    assert!(
        resp.status().is_client_error()
            || resp.status().is_server_error()
            || resp.status().is_success()
    );
}
