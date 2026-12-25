use super::*;

#[tokio::test]
async fn responses_retries_without_previous_response_id_on_not_found() {
    let (events, _scope) = output_limits::capture();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(PreviousResponseNotFoundResponder)
        .expect(2)
        .mount(&server)
        .await;

    let provider = responses_provider(&server);
    let mut options = options_with_previous_response_id(Some("resp_stale"));
    options.session_id = Some("resumed-session".to_string());
    options.request_purpose = Some("agent_loop".to_string());
    options
        .responses
        .as_mut()
        .expect("Responses options")
        .prompt_cache_key = Some(SESSION_CACHE_KEY.to_string());
    let stream = provider
        .chat_stream_with_options(
            &[Message::user("hello")],
            &[],
            None,
            "gpt-5.6",
            Some(&options),
        )
        .await
        .expect("fallback retry without previous_response_id must succeed");

    assert_eq!(collect_tokens(stream).await, "hi");

    // First request chained the stale id; the retry dropped it but kept the
    // full input array, so no context was lost.
    let requests = server.received_requests().await.expect("requests recorded");
    output_limits::assert_requests(&events, &requests, None, "omitted");
    assert_eq!(requests.len(), 2);
    let first: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    let second: serde_json::Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(first["previous_response_id"], "resp_stale");
    assert!(second.get("previous_response_id").is_none());
    assert_eq!(first["input"], second["input"]);
    assert_eq!(first["prompt_cache_key"], SESSION_CACHE_KEY);
    assert_eq!(second["prompt_cache_key"], SESSION_CACHE_KEY);
    assert!(!first.to_string().contains("resumed-session"));
    assert!(!second.to_string().contains("resumed-session"));
}

#[test]
fn chat_only_guidance_requires_an_explicit_instruction_on_a_pinned_responses_instance() {
    let mut provider = OpenAIProvider::new("fixture");
    let status = reqwest::StatusCode::BAD_REQUEST;
    let hint = "Please use the Chat Completions API.";
    assert!(matches!(
        provider.responses_error(status, hint),
        LLMError::Api(_)
    ));
    provider =
        provider.with_pinned_inference_protocol(OpenAiWireProtocol::Responses, Client::new());
    assert!(matches!(
        provider.responses_error(reqwest::StatusCode::TOO_MANY_REQUESTS, hint),
        LLMError::Api(_)
    ));
    for other in [
        "Do not use Chat Completions.",
        "Unsupported parameter from /v1/chat/completions",
        "The parameter requires Chat Completions.",
        r#"{"error":{"message":"Use Chat Completions","param":"tools"}}"#,
        r#"{"error":{"message":"Invalid input","param":"Use Chat Completions"}}"#,
        "This model only supports Chat Completions and Responses.",
    ] {
        assert!(
            matches!(provider.responses_error(status, other), LLMError::Api(message) if message.ends_with(other))
        );
    }
    for directive in [
        hint,
        "Did you mean to use v1/chat/completions?",
        "This model is only supported on the Chat Completions endpoint.",
        r#"{"message":"This model requires the Chat Completions API."}"#,
    ] {
        assert!(matches!(
            provider.responses_error(status, directive),
            LLMError::RequestFailed(_)
        ));
    }
}

#[tokio::test]
async fn responses_pin_explains_chat_only_rejection_without_switching_protocol() {
    for (stale, message) in [
        (false, "Use the /v1/chat/completions endpoint instead."),
        (
            true,
            r#"{"error":{"message":"This model only supports Chat Completions."}}"#,
        ),
    ] {
        let server = MockServer::start().await;
        if stale {
            Mock::given(method("POST"))
                .and(path("/v1/responses"))
                .respond_with(
                    ResponseTemplate::new(404).set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY),
                )
                .up_to_n_times(1)
                .with_priority(1)
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .respond_with(ResponseTemplate::new(400).set_body_string(message))
            .expect(1)
            .mount(&server)
            .await;
        let provider = explicit_wire_fixture_provider(
            format!("{}/v1", server.uri()),
            Some("responses"),
            vec![],
        )
        .await;
        let options = options_with_previous_response_id(stale.then_some("resp_stale"));
        let error = provider
            .chat_stream_with_options(
                &[Message::user("hello")],
                &[],
                None,
                "alias",
                Some(&options),
            )
            .await
            .err()
            .expect("a protocol rejection must surface to the caller");

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1 + usize::from(stale));
        assert!(requests
            .iter()
            .all(|request| request.url.path() == "/v1/responses"));
        assert!(matches!(error, LLMError::RequestFailed(message)
            if message.contains("pinned to responses") && message.contains("chat_completions")));
    }
}

#[tokio::test]
async fn responses_does_not_retry_unrelated_400_errors() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(ResponseTemplate::new(400).set_body_string(
            r#"{"error":{"message":"The model `gpt-x` does not exist","type":"invalid_request_error","param":"model","code":"model_not_found"}}"#,
        ))
        .expect(1)
        .mount(&server)
        .await;

    let provider = responses_provider(&server);
    let options = options_with_previous_response_id(Some("resp_stale"));
    let error = match provider
        .chat_stream_with_options(
            &[Message::user("hello")],
            &[],
            None,
            "gpt-5.2",
            Some(&options),
        )
        .await
    {
        Ok(_) => panic!("unrelated 400 must not trigger the continuation fallback"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("model_not_found"));
}

#[tokio::test]
async fn responses_does_not_retry_not_found_when_no_continuation_was_sent() {
    // A broken upstream that answers `previous_response_not_found` even though
    // no id was sent must NOT put the provider into a retry loop.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(ResponseTemplate::new(400).set_body_string(PREVIOUS_RESPONSE_NOT_FOUND_BODY))
        .expect(1)
        .mount(&server)
        .await;

    let provider = responses_provider(&server);
    let options = options_with_previous_response_id(None);
    let error = match provider
        .chat_stream_with_options(
            &[Message::user("hello")],
            &[],
            None,
            "gpt-5.2",
            Some(&options),
        )
        .await
    {
        Ok(_) => panic!("no continuation sent → surface the upstream error as-is"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("previous_response_not_found"));
}

#[tokio::test]
async fn chat_fallback_recovers_a_stale_continuation_with_the_full_responses_input() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(400).set_body_string("Use the /responses API"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(PreviousResponseNotFoundResponder)
        .expect(2)
        .mount(&server)
        .await;

    let provider = OpenAIProvider::new("fixture").with_base_url(server.uri());
    let mut options = options_with_previous_response_id(Some("resp_stale"));
    options.responses.as_mut().unwrap().input_messages = Some(vec![Message::user("full input")]);
    let stream = provider
        .chat_stream_with_options(
            &[Message::user("delta")],
            &[],
            Some(128),
            "alias",
            Some(&options),
        )
        .await
        .unwrap();
    assert_eq!(collect_tokens(stream).await, "hi");

    let requests = server.received_requests().await.unwrap();
    let mut first = requests[1].body_json::<serde_json::Value>().unwrap();
    let retry = requests[2].body_json::<serde_json::Value>().unwrap();
    assert_eq!(first["input"][0]["content"], "full input");
    assert_eq!(
        first
            .as_object_mut()
            .unwrap()
            .remove("previous_response_id")
            .unwrap(),
        "resp_stale"
    );
    assert_eq!(first, retry);
}
