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
async fn tool_history_masks_values_and_preserves_tool_contracts_on_the_wire() {
    use bamboo_domain::{FunctionCall, FunctionSchema, ToolCall, ToolSchema};
    let mut config = Config::default();
    config.http_proxy = "http://127.0.0.1:9".into();
    config
        .keyword_masking
        .entries
        .push(KeywordEntry::exact("fixture"));
    let args = r#"{"fixture":"f\u0069xture","name":"fixture"}"#;
    let messages = [
        Message::user("check"),
        Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "call_fixture".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "fixture_fn".into(),
                    arguments: args.into(),
                },
            }]),
        ),
        Message::tool_result("call_fixture", args),
    ];
    let tools = [ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: "fixture_fn".into(),
            description: "check fixture".into(),
            parameters: json!({"type":"object","properties":{"fixture":{"type":"string"},"name":{"type":"string"}},"required":["fixture","name"]}),
        },
    }];
    for (kind, responses, function, declaration, schema, argument) in [
        (
            "openai",
            false,
            "/messages/1/tool_calls/0/function",
            "/tools/0/function",
            "parameters",
            "arguments",
        ),
        (
            "openai",
            true,
            "/input/1",
            "/tools/0",
            "parameters",
            "arguments",
        ),
        (
            "anthropic",
            false,
            "/messages/1/content/0",
            "/tools/0",
            "input_schema",
            "input",
        ),
        (
            "gemini",
            false,
            "/contents/1/parts/0/functionCall",
            "/tools/0/functionDeclarations/0",
            "parametersJsonSchema",
            "args",
        ),
    ] {
        let server = MockServer::start().await;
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
            .chat_stream_with_options(&messages, &tools, Some(64), "fixture-model", None)
            .await
            .is_err());
        let requests = server.received_requests().await.unwrap();
        let body: Value = requests[0].body_json().unwrap();
        let call = body
            .pointer(function)
            .unwrap_or_else(|| panic!("{function} in {body}"));
        let tool = body
            .pointer(declaration)
            .unwrap_or_else(|| panic!("{declaration} in {body}"));
        assert_eq!(call["name"], "fixture_fn");
        assert_eq!(tool["name"], "fixture_fn");
        assert_eq!(tool["description"], "check [MASKED]");
        assert_eq!(
            tool[schema]["required"],
            json!(["fixture", "name"]),
            "{body}"
        );
        let result = match kind {
            "gemini" => "/contents/2/parts/0/functionResponse/response",
            "anthropic" => "/messages/2/content/0/content",
            _ if responses => "/input/2/output",
            _ => "/messages/2/content",
        };
        for doc in [
            &call[argument],
            body.pointer(result)
                .unwrap_or_else(|| panic!("{result} in {body}")),
        ] {
            let value: Value = match doc.as_str() {
                Some(encoded) => serde_json::from_str(encoded).unwrap(),
                None => doc.clone(),
            };
            assert_eq!(
                value,
                json!({"fixture":"[MASKED]","name":"[MASKED]"}),
                "{body}"
            );
        }
        assert_eq!(
            messages[1].tool_calls.as_ref().unwrap()[0]
                .function
                .arguments,
            args
        );
        assert_eq!(messages[2].content, args);
    }
}

#[tokio::test]
async fn masking_presets_match_preview_and_block_across_protocols_and_retry() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    let sample = "/Users/demo_user/file.rs 119999200002290015";
    let mut config = Config::default();
    config.http_proxy = "http://127.0.0.1:9".into();
    config.keyword_masking = serde_json::from_value(json!({"presets_v2":{
        "actions":{"path":"mask","china_resident_id":"mask","credential_mode":"block"},
        "strict":true
    }}))
    .unwrap();
    let checked = crate::masking::preview(&config.keyword_masking, sample).unwrap();
    let preview = checked.text.unwrap();
    assert_eq!(checked.report.replacements, 2);
    assert!(preview.starts_with("/Users/[PATH_") && preview.contains("]/file.rs [CN_ID_"));
    let session = bamboo_domain::Session::new("synthetic", "fixture-model");
    for (kind, responses, pointer) in [
        ("openai", false, "/messages/0/content"),
        ("openai", true, "/input/0/content"),
        ("anthropic", false, "/messages/0/content"),
        ("gemini", false, "/contents/0/parts"),
    ] {
        let server = MockServer::start().await;
        let mut options = LLMRequestOptions::default();
        if responses {
            options.responses = Some(ResponsesRequestOptions {
                previous_response_id: Some("resp_stale".into()),
                store: Some(false),
                ..Default::default()
            });
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                    "error":{"code":"previous_response_not_found","param":"previous_response_id",
                    "message":"Previous response with id 'resp_stale' not found."}
                })))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400).set_body_string("fixture rejection"))
            .expect(1)
            .mount(&server)
            .await;
        let instance = serde_json::from_value(json!({
            "provider_type":kind, "enabled":true, "api_key":"fixture-key", "base_url":server.uri(),
            "responses_only_models": if responses {vec!["fixture-model"]} else {vec![]},
        }))
        .unwrap();
        let provider = create_provider_from_instance(&config, &instance, std::env::temp_dir())
            .await
            .unwrap();
        for (input, held) in [("password=example-private", true), (sample, false)] {
            let error = scope_completion_diagnostics(
                CompletionDiagnostics::for_agent_round(None).with_masking_conversation(&session),
                provider.chat_stream_with_options(
                    &[Message::user(input)],
                    &[],
                    Some(128),
                    "fixture-model",
                    Some(&options),
                ),
            )
            .await
            .err()
            .expect("held or rejected by loopback");
            assert_eq!(crate::masking::is_hold(&error), held, "{kind} {error}");
            if held {
                assert!(!error.to_string().contains("example-private"));
                assert!(server.received_requests().await.unwrap().is_empty());
            }
        }
        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), if responses { 2 } else { 1 });
        let mut first = None;
        for request in calls {
            let body: Value = request.body_json().unwrap();
            for marker in ["demo_user", "119999200002290015", "example-private"] {
                assert!(!body.to_string().contains(marker));
            }
            let data = body.pointer(pointer).unwrap();
            let text = data
                .as_str()
                .or_else(|| data.pointer("/0/text").and_then(Value::as_str))
                .unwrap();
            assert!(text.starts_with("/Users/[PATH_") && text.contains("]/file.rs [CN_ID_"));
            assert_ne!(text, preview);
            assert_eq!(text, first.get_or_insert_with(|| text.to_owned()).as_str());
        }
    }
}

#[tokio::test]
async fn manual_preview_matches_final_provider_text_without_touching_identifiers() {
    let sample = "demo 青熊示例!";
    let mut config = Config::default();
    // Avoid system proxy discovery. The provider builder always excludes
    // loopback from explicit proxies.
    config.http_proxy = "http://127.0.0.1:9".into();
    config.keyword_masking = KeywordMaskingConfig {
        presets_v2: None,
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

// Echo only what crossed the HTTP boundary. No fixture knows a placeholder
// ahead of time, and no single SSE frame carries a complete reply alias.
fn echo_masked_call(request: &wiremock::Request) -> ResponseTemplate {
    let body: Value = request.body_json().unwrap();
    let input = body["messages"][0]["content"].as_str().unwrap();
    let (answer, path) = input.rsplit_once(' ').unwrap();
    let args = json!({"file_path": path}).to_string();
    let mut sse = String::new();
    let mut emit = |delta: Value, finish: Option<&str>| {
        let event = json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
        sse.push_str(&format!("data: {event}\n\n"));
    };
    for ch in answer.chars() {
        emit(json!({"content":ch.to_string()}), None);
    }
    let (prefix, suffix) = args.split_at(args.len() / 2);
    emit(
        json!({"tool_calls":[{"index":0, "id":"call_read","type":"function",
        "function":{"name":"Read","arguments":prefix}}]}),
        None,
    );
    emit(
        json!({"tool_calls":[{"index":0,"function":{"arguments":suffix}}]}),
        None,
    );
    emit(json!({}), Some("tool_calls"));
    sse.push_str("data: [DONE]\n\n");
    ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream")
}

#[tokio::test]
async fn masking_agent_restores_fragmented_echo_and_masks_it_again_on_replay() {
    for (replies, paths) in [(true, true), (false, true), (true, false), (false, false)] {
        echo_round_trip(replies, paths).await;
    }
}

async fn echo_round_trip(replies: bool, paths: bool) {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use crate::LLMChunk;
    use bamboo_domain::{FunctionCall, Session, ToolCall};
    use futures::StreamExt;

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(echo_masked_call)
        .expect(2)
        .mount(&server)
        .await;
    let mut config = Config::default();
    config.http_proxy = "http://127.0.0.1:9".into();
    config.keyword_masking = serde_json::from_value(json!({
        "entries":[{"pattern":"private-project"}],
        "presets_v2":{"actions":{"email":"mask","path":"mask"}}
    }))
    .unwrap();
    let policy = config.keyword_masking.presets_v2.as_mut().unwrap();
    // Keep the legacy case entirely free of restore flags on input.
    if replies || paths {
        policy.restore_replies = replies;
        policy.restore_file_paths = paths;
    }
    let instance = serde_json::from_value(json!({
        "provider_type":"openai", "enabled":true, "api_key":"fixture-key", "base_url":server.uri()
    }))
    .unwrap();
    let provider = create_provider_from_instance(&config, &instance, std::env::temp_dir())
        .await
        .unwrap();
    let session = Session::new("synthetic", "fixture-model");
    let round = || CompletionDiagnostics::for_agent_round(None).with_masking_conversation(&session);
    let completion = round();
    let answer = "demo@example.invalid private-project";
    let path = "/Users/demo_user/file.rs";
    let mut history = vec![Message::user(format!("{answer} {path}"))];
    let stream = scope_completion_diagnostics(
        completion.clone(),
        provider.chat_stream_with_options(&history, &[], Some(256), "fixture-model", None),
    )
    .await
    .unwrap();
    let first: Value = server.received_requests().await.unwrap()[0]
        .body_json()
        .unwrap();
    let (wire_answer, wire_path) = first["messages"][0]["content"]
        .as_str()
        .unwrap()
        .rsplit_once(' ')
        .unwrap();
    let expected_answer = if replies { answer } else { wire_answer };
    let expected_path = if paths { path } else { wire_path };
    let restore = completion.take_masking_restore();
    let mut stream = restore.stream(stream);
    let mut reply = String::new();
    let mut args = String::new();
    while let Some(chunk) = stream.next().await {
        match chunk.unwrap() {
            LLMChunk::Token(text) => {
                reply.push_str(&text);
                assert!(
                    expected_answer.starts_with(&reply),
                    "partial alias reached visible output"
                );
            }
            LLMChunk::ToolCallsIndexed(parts) => {
                for (index, call) in parts {
                    assert_eq!(index, 0);
                    args.push_str(&call.function.arguments);
                }
            }
            _ => {}
        }
    }
    assert_eq!(reply, expected_answer);
    assert!(args.contains("[PATH_"));
    restore.tool_arguments("Read", &mut args);
    assert_eq!(
        serde_json::from_str::<Value>(&args).unwrap(),
        json!({"file_path":expected_path})
    );

    let counts = provider.masking_activity();
    assert_eq!(counts.requests, 1);
    assert_eq!(counts.replacements, 3);
    assert_eq!(counts.restored_text, if replies { 2 } else { 0 });
    assert_eq!(counts.restored_tool_arguments, u64::from(paths));
    for label in ["EMAIL", "MANUAL", "PATH"] {
        assert_eq!(counts.by_category[label], 1);
    }

    history.push(Message::assistant(
        reply,
        Some(vec![ToolCall {
            id: "call_read".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Read".into(),
                arguments: args,
            },
        }]),
    ));
    history.push(Message::tool_result("call_read", "ok"));
    let _next_stream = scope_completion_diagnostics(
        round(),
        provider.chat_stream_with_options(&history, &[], Some(256), "fixture-model", None),
    )
    .await
    .unwrap();
    let requests = server.received_requests().await.unwrap();
    for request in &requests {
        let wire = std::str::from_utf8(&request.body).unwrap();
        for private in ["demo@example.invalid", "private-project", "demo_user"] {
            assert!(!wire.contains(private));
        }
        for alias in [
            "[EMAIL_",
            if replies { "[MANUAL_" } else { "[MASKED]" },
            "[PATH_",
        ] {
            assert!(wire.contains(alias));
        }
    }
    let replay: Value = requests[1].body_json().unwrap();
    let assistant = &replay["messages"][1];
    let text = assistant["content"].as_str().unwrap();
    assert_eq!(text, wire_answer);
    assert!(assistant["tool_calls"][0]["function"]["arguments"]
        .as_str()
        .unwrap()
        .contains("[PATH_"));
}
