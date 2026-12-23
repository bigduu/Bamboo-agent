use super::*;

#[actix_web::test]
async fn test_anthropic_complete_endpoint_exists() {
    let provider = RecordingProvider::new(MODEL);
    let state = create_anthropic_state(&provider, false).await;
    let body = request_json(
        state,
        test::TestRequest::post()
            .uri("/anthropic/v1/complete")
            .set_json(json!({
                "model": "claude-3-5-sonnet-20241022",
                "prompt": "\n\nHuman: Hello\n\nAssistant:",
                "max_tokens_to_sample": 1024
            })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(body["type"], "completion");
    assert_eq!(body["completion"], "ok");
    assert_eq!(body["model"], MODEL);
    let calls = provider.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].max_output_tokens, Some(1024));
    assert_eq!(
        calls[0].messages[0].content,
        "\n\nHuman: Hello\n\nAssistant:"
    );
}

#[actix_web::test]
async fn test_anthropic_complete_requires_json_body() {
    rejects_missing_body("/anthropic/v1/complete").await;
}

#[actix_web::test]
async fn test_anthropic_get_models_endpoint() {
    let provider = RecordingProvider::new(MODEL);
    let state = create_anthropic_state(&provider, false).await;
    let body = request_json(
        state,
        test::TestRequest::get().uri("/anthropic/v1/models"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(body["data"][0]["id"], MODEL);
    assert_eq!(body["data"][0]["type"], "model");
    assert!(provider.calls().is_empty());
}
