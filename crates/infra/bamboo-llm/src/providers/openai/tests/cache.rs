use super::*;

#[tokio::test]
async fn agent_loop_cache_affinity_key_reaches_actual_responses_body_without_session_id() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;

    let provider = responses_provider(&server);
    let options = planned_agent_loop_options();
    let _stream = provider
        .chat_stream_with_options(
            &[Message::user("hello")],
            &[],
            None,
            "gpt-5.6-sol",
            Some(&options),
        )
        .await
        .expect("agent-loop Responses request");

    let requests = server.received_requests().await.expect("requests recorded");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["prompt_cache_key"], SESSION_CACHE_KEY);
    assert!(!body.to_string().contains("raw-session-must-not-reach-wire"));
}

#[tokio::test]
async fn responses_request_overrides_replace_or_remove_generated_affinity_key() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(2)
        .mount(&server)
        .await;

    let replace_provider = responses_provider(&server).with_request_overrides(Some(
        prompt_cache_key_override(BodyPatch {
            path: "prompt_cache_key".to_string(),
            op: BodyPatchOp::Set,
            value: Some(PatchValue::Json(json!("operator-key"))),
        }),
    ));
    let remove_provider = responses_provider(&server).with_request_overrides(Some(
        prompt_cache_key_override(BodyPatch {
            path: "prompt_cache_key".to_string(),
            op: BodyPatchOp::Remove,
            value: None,
        }),
    ));
    let options = planned_agent_loop_options();

    for provider in [&replace_provider, &remove_provider] {
        let _stream = provider
            .chat_stream_with_options(
                &[Message::user("hello")],
                &[],
                None,
                "gpt-5.6-sol",
                Some(&options),
            )
            .await
            .expect("overridden Responses request");
    }

    let requests = server.received_requests().await.expect("requests recorded");
    let replaced: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    let removed: serde_json::Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(replaced["prompt_cache_key"], "operator-key");
    assert!(removed.get("prompt_cache_key").is_none());
}

#[tokio::test]
async fn responses_can_disable_generated_explicit_cache_without_dropping_key() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;

    let provider = responses_provider(&server).with_explicit_prompt_cache(false);
    let mut stable = Message::user("stable prefix");
    stable.id = "stable-message".to_string();
    let options = LLMRequestOptions {
        responses: Some(ResponsesRequestOptions {
            prompt_cache_key: Some("session-cache-key".to_string()),
            ..Default::default()
        }),
        cache: Some(crate::cache::PromptCachePlan {
            breakpoint_message_ids: vec!["stable-message".to_string()],
            ..Default::default()
        }),
        ..Default::default()
    };

    let _stream = provider
        .chat_stream_with_options(&[stable], &[], None, "gpt-5.6-sol", Some(&options))
        .await
        .expect("Responses request without generated explicit cache fields");

    let requests = server.received_requests().await.expect("requests recorded");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["prompt_cache_key"], "session-cache-key");
    assert!(body.get("prompt_cache_options").is_none());
    assert!(!body.to_string().contains("prompt_cache_breakpoint"));
}

#[tokio::test]
async fn responses_engine_default_preserves_explicit_caller_policy() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;

    let guide = bamboo_domain::ContextBlock::new(
        ContextBlockType::ToolGuide,
        bamboo_domain::ContextBlockPriority::High,
        bamboo_domain::ContextBlockStability::SessionStable,
        "Tool guide",
        "fixed caller guide",
    )
    .render_runtime_context_message();
    let mut options = planned_agent_loop_options();
    let explicit = json!({"mode": "explicit", "ttl": "12h"});
    options.responses.as_mut().unwrap().prompt_cache_options = Some(explicit.clone());
    let cache = crate::cache::PromptCachePlan {
        breakpoint_message_ids: vec![guide.id.clone()],
        ..Default::default()
    };
    options.cache = Some(cache.clone());
    let ir = PromptIR {
        segments: vec![crate::prompt_ir::Segment::new(
            SegmentRole::StablePrefix,
            vec![guide],
        )],
        cache,
        ..Default::default()
    };
    let _stream = responses_provider(&server)
        .chat_stream_ir(&ir, &[], None, "gpt-5.6-sol", Some(&options))
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let body: Value = requests[0].body_json().unwrap();
    assert_eq!(body["prompt_cache_options"], explicit);
    assert_eq!(
        body["input"][0]["content"][0]["prompt_cache_breakpoint"]["mode"],
        "explicit",
    );
}

#[tokio::test]
async fn responses_direct_multi_marker_caller_keeps_explicit_default() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(RESPONSES_SSE_OK),
        )
        .expect(1)
        .mount(&server)
        .await;

    let messages = (1..=4)
        .map(|index| Message::user(format!("fixed caller breakpoint {index}")))
        .collect::<Vec<_>>();
    let mut options = planned_agent_loop_options();
    options.cache = Some(crate::cache::PromptCachePlan {
        breakpoint_message_ids: messages.iter().map(|message| message.id.clone()).collect(),
        ..Default::default()
    });
    let _stream = responses_provider(&server)
        .chat_stream_with_options(&messages, &[], None, "gpt-5.6-sol", Some(&options))
        .await
        .unwrap();

    let requests = server.received_requests().await.unwrap();
    let body: Value = requests[0].body_json().unwrap();
    let markers = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["content"].as_array())
        .flatten()
        .filter(|part| part["prompt_cache_breakpoint"]["mode"] == "explicit")
        .count();
    assert_eq!(markers, 4);
    assert_eq!(body["prompt_cache_options"]["mode"], "explicit");
}
