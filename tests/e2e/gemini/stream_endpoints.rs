use super::*;

#[actix_web::test]
async fn test_gemini_stream_generate_content_endpoint_exists() {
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
        true,
    )
    .await;
    assert_eq!(call.messages[0].content, "Hello");
}

#[actix_web::test]
async fn test_gemini_stream_generate_content_content_type() {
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
        true,
    )
    .await;
    assert_eq!(call.messages.len(), 1);
    assert_eq!(call.messages[0].role, Role::User);
}

#[actix_web::test]
async fn test_gemini_stream_generate_content_requires_json_body() {
    rejects_missing_body("/gemini/v1beta/models/gemini-2.0-flash-exp:streamGenerateContent").await;
}

#[actix_web::test]
async fn test_gemini_stream_with_tools() {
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
                                        "type": "string"
                                    }
                                }
                            }
                        }
                    ]
                }
            ]
        }),
        MODEL,
        true,
    )
    .await;
    assert_eq!(call.tools, ["get_weather"]);
    assert_eq!(call.messages[0].content, "What is the weather?");
}
