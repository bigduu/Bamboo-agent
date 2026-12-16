use std::sync::Arc;

use bamboo_agent_core::{
    FunctionCall, Message, Session, Storage, Tool, ToolCall, ToolCtx, ToolError, ToolOutcome,
};
use bamboo_server_tools::SessionInspectorTool;
use bamboo_storage::SessionStoreV2;
use serde_json::{json, Value};

fn context(session_id: &str, tool_call_id: &str) -> ToolCtx {
    let mut context = ToolCtx::none(tool_call_id);
    context.session_id = Some(Arc::from(session_id));
    context
}

fn call(id: &str, name: &str, arguments: Value) -> ToolCall {
    ToolCall {
        id: id.to_string(),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: name.to_string(),
            arguments: arguments.to_string(),
        },
    }
}

fn history_call(id: &str, action: &str, message_id: Option<&str>) -> ToolCall {
    let arguments = match message_id {
        Some(message_id) => json!({"action":action,"message_id":message_id}),
        None => json!({"action":action}),
    };
    call(id, "session_history", arguments)
}

fn identified(mut message: Message, id: &str) -> Message {
    message.id = id.to_string();
    message
}

fn archived(mut message: Message) -> Message {
    message.compressed = true;
    message
}

fn completed(outcome: ToolOutcome) -> Value {
    let ToolOutcome::Completed(result) = outcome else {
        panic!("expected completed tool outcome")
    };
    assert!(result.success, "{}", result.result);
    serde_json::from_str(&result.result).expect("tool result JSON")
}

fn returned_message_ids(result: &Value) -> Vec<String> {
    result["turns"]
        .as_array()
        .expect("turns")
        .iter()
        .flat_map(|turn| turn["messages"].as_array().expect("turn messages"))
        .map(|message| message["id"].as_str().expect("message id").to_string())
        .collect()
}

#[tokio::test]
async fn read_slice_reconstructs_large_multibyte_text_without_replaying_private_parts() {
    use bamboo_domain::{ImageUrlRef, MessagePart};
    use sha2::{Digest, Sha256};

    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap(),
    );
    let mut session = Session::new("slice-text-session", "test-model");
    let legacy = "Original heading 🪭";
    let multipart = "你好, é 🙂\n".repeat(4_000);
    let mut message = archived(identified(
        Message::user_with_parts(
            legacy,
            vec![
                MessagePart::Text {
                    text: legacy.into(),
                },
                MessagePart::Text {
                    text: multipart.clone(),
                },
                MessagePart::ImageUrl {
                    image_url: ImageUrlRef {
                        url: "https://example.com/PRIVATE-IMAGE.png".into(),
                        detail: None,
                    },
                },
                MessagePart::Text {
                    text: "Final paragraph".into(),
                },
            ],
        ),
        "large-user-text",
    ));
    message.reasoning = Some("PRIVATE-REASONING".into());
    session.add_message(message);
    session.add_message(identified(
        Message::assistant("Short answer", None),
        "answer",
    ));
    let mut multipart_only = Message::user("");
    multipart_only.content_parts = Some(vec![MessagePart::Text {
        text: "Only text part".into(),
    }]);
    session.add_message(identified(multipart_only, "parts-only"));
    store.save_session(&session).await.unwrap();
    let before = store.load_session(&session.id).await.unwrap().unwrap();

    let tool = SessionInspectorTool::current(store.clone(), store.clone());
    let expected = format!("{legacy}\n\n{multipart}\n\nFinal paragraph");
    let expected_digest = hex::encode(Sha256::digest(expected.as_bytes()));
    let total_chars = expected.chars().count();
    assert!(total_chars > 20_000);
    let mut reconstructed = String::new();
    let mut offset = 0;
    loop {
        let page = completed(tool.invoke(
            json!({"action":"read_slice","message_id":"large-user-text","offset":offset,"max_chars":7001}),
            context(&session.id, "direct-slice"),
        ).await.unwrap());
        assert_eq!(page["available"], true);
        assert_eq!(page["archived"], true);
        assert_eq!(page["offset"], offset);
        assert_eq!(page["total_chars"], total_chars);
        assert_eq!(page["content_sha256"], expected_digest);
        let content = page["content"].as_str().unwrap();
        assert_eq!(content.chars().count(), 7001.min(total_chars - offset));
        assert!(!page.to_string().contains("PRIVATE-"));
        reconstructed.push_str(content);
        let Some(next) = page["next_offset"].as_u64() else {
            break;
        };
        assert_eq!(next as usize, offset + 7001);
        offset = next as usize;
    }
    assert_eq!(reconstructed, expected);

    let default = completed(
        tool.invoke(
            json!({"action":"read_slice","message_id":"large-user-text"}),
            context(&session.id, "direct-slice"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(default["next_offset"], 2_000);
    assert_eq!(default["content"].as_str().unwrap().chars().count(), 2_000);

    for (message_id, content) in [("answer", "Short answer"), ("parts-only", "Only text part")] {
        let page = completed(
            tool.invoke(
                json!({"action":"read_slice","message_id":message_id}),
                context(&session.id, "direct-slice"),
            )
            .await
            .unwrap(),
        );
        assert_eq!(page["content"], content);
        assert_eq!(page["offset"], 0);
        assert_eq!(page["next_offset"], Value::Null);
    }
    let eof = completed(
        tool.invoke(
            json!({"action":"read_slice","message_id":"large-user-text","offset":total_chars}),
            context(&session.id, "direct-slice"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(eof["content"], "");
    assert_eq!(eof["next_offset"], Value::Null);
    let too_far = tool
        .invoke(
            json!({"action":"read_slice","message_id":"large-user-text","offset":total_chars+1}),
            context(&session.id, "direct-slice"),
        )
        .await;
    assert!(matches!(too_far, Err(ToolError::InvalidArguments(_))));
    let persisted = store.load_session(&session.id).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(persisted.messages).unwrap(),
        serde_json::to_value(before.messages).unwrap()
    );
}

#[tokio::test]
async fn read_slice_recovers_only_ordinary_results_from_complete_mixed_batches() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap(),
    );
    let mut session = Session::new("mixed-slice", "test-model");
    session.add_message(identified(Message::user("current"), "request"));
    for batch in ["complete", "missing", "duplicate", "hidden", "interrupted"] {
        let lookup_id = format!("lookup-{batch}");
        let read_id = format!("read-{batch}");
        session.add_message(archived(identified(
            Message::assistant(
                "generated",
                Some(vec![
                    call(
                        &lookup_id,
                        "session_history_current",
                        json!({"action":"search_current","query":"previous"}),
                    ),
                    call(&read_id, "Read", json!({"path":"example.txt"})),
                ]),
            ),
            &format!("batch-{batch}"),
        )));
        let mut ordinary = identified(
            Message::tool_result(&read_id, "普通结果🪭"),
            &format!("ordinary-{batch}"),
        );
        if batch == "hidden" {
            ordinary.metadata = Some(json!({"hidden_from_ui":true}));
        }
        session.add_message(archived(ordinary));
        if batch == "missing" {
            continue;
        }
        if batch == "interrupted" {
            session.add_message(Message::assistant("interruption", None));
        }
        session.add_message(archived(identified(
            Message::tool_result(&lookup_id, "generated history"),
            &format!("history-{batch}"),
        )));
        if batch == "duplicate" {
            session.add_message(Message::tool_result(&lookup_id, "duplicate history"));
        }
    }
    session.add_message(Message::assistant(
        "",
        Some(vec![call(
            "slice",
            "session_history_current",
            json!({"action":"read_slice","message_id":"ordinary-complete"}),
        )]),
    ));
    store.save_session(&session).await.unwrap();
    let tool = SessionInspectorTool::current(store.clone(), store);
    let page = completed(
        tool.invoke(
            json!({"action":"read_slice","message_id":"ordinary-complete","offset":2,"max_chars":2}),
            context(&session.id, "slice"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(page["archived"], true);
    assert_eq!(page["content"], "结果");
    assert_eq!(page["next_offset"], 4);
    for id in [
        "request",
        "batch-complete",
        "history-complete",
        "ordinary-hidden",
        "ordinary-missing",
        "ordinary-duplicate",
        "ordinary-interrupted",
    ] {
        let result = completed(
            tool.invoke(
                json!({"action":"read_slice","message_id":id}),
                context(&session.id, "slice"),
            )
            .await
            .unwrap(),
        );
        assert_eq!(result["available"], false, "{id}");
    }
    let turns = completed(
        tool.invoke(
            json!({"action":"read_current"}),
            context(&session.id, "slice"),
        )
        .await
        .unwrap(),
    );
    assert!(!returned_message_ids(&turns).contains(&"ordinary-complete".to_string()));
}

#[tokio::test]
async fn read_slice_rejects_scope_overrides_and_excluded_history_records() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap(),
    );
    let mut foreign = Session::new("slice-foreign-session", "test-model");
    foreign.add_message(identified(Message::user("FOREIGN"), "foreign-message"));
    store.save_session(&foreign).await.unwrap();

    let mut session = Session::new("slice-scope-session", "test-model");
    session.add_message(identified(Message::system("HOST-ONLY"), "system-message"));
    session.add_message(identified(Message::user("Old request"), "old-request"));
    let mut hidden = identified(Message::user("INTERNAL RUNTIME"), "runtime-resume");
    hidden.metadata = Some(json!({"runtime_kind":"retry_resume"}));
    session.add_message(hidden);
    session.add_message(identified(
        Message::tool_result("no-such-call", "ORPHANED"),
        "orphan-result",
    ));
    let generated_call = call(
        "old-slice",
        "session_history_current",
        json!({"action":"read_slice","message_id":"old-request"}),
    );
    session.add_message(identified(
        Message::assistant("", Some(vec![generated_call])),
        "generated-call",
    ));
    session.add_message(identified(
        Message::tool_result("old-slice", "GENERATED"),
        "generated-result",
    ));
    session.add_message(identified(
        Message::user("CURRENT-REQUEST"),
        "current-request",
    ));
    session.add_message(Message::assistant(
        "",
        Some(vec![call(
            "this-slice",
            "session_history_current",
            json!({"action":"read_slice","message_id":"old-request"}),
        )]),
    ));
    session.add_message(identified(
        Message::assistant("AFTER-READ-BOUNDARY", None),
        "later-message",
    ));
    store.save_session(&session).await.unwrap();

    let tool = SessionInspectorTool::current(store.clone(), store.clone());
    let unavailable = json!({"contract_version":1,"action":"read_slice","available":false,"unavailable_reason":"message_unavailable"});
    for message_id in [
        "unknown",
        "foreign-message",
        "system-message",
        "runtime-resume",
        "orphan-result",
        "generated-call",
        "generated-result",
        "current-request",
        "later-message",
    ] {
        let page = completed(
            tool.invoke(
                json!({"action":"read_slice","message_id":message_id}),
                context(&session.id, "this-slice"),
            )
            .await
            .unwrap(),
        );
        assert_eq!(page, unavailable, "{message_id}");
    }
    for arguments in [
        json!({"action":"read_slice","message_id":"foreign-message","session_id":foreign.id}),
        json!({"action":"read_slice","message_id":"old-request","path":"session.json"}),
        json!({"action":"read_slice","message_id":"old-request","max_chars":0}),
        json!({"action":"read_slice","message_id":"old-request","max_chars":20001}),
    ] {
        let result = tool
            .invoke(arguments, context(&session.id, "this-slice"))
            .await;
        assert!(matches!(result, Err(ToolError::InvalidArguments(_))));
    }
    for legacy_tool in [
        SessionInspectorTool::self_only(store.clone(), store.clone()),
        SessionInspectorTool::host_routed(store.clone(), store.clone()),
    ] {
        let result = legacy_tool
            .invoke(
                json!({"action":"read_slice","message_id":"old-request"}),
                context(&session.id, "this-slice"),
            )
            .await;
        assert!(matches!(result, Err(ToolError::InvalidArguments(_))));
    }
}

#[tokio::test]
async fn read_around_returns_complete_anchor_chain_and_chronological_neighbors_without_mutation() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap(),
    );
    let mut session = Session::new("around-exact-session", "test-model");
    session.add_message(identified(
        Message::system("host context"),
        "system-message",
    ));
    session.add_message(archived(identified(
        Message::user("archived neighbor request"),
        "before-user",
    )));
    session.add_message(archived(identified(
        Message::assistant("archived neighbor answer", None),
        "before-answer",
    )));
    session.add_message(identified(Message::user("anchor request"), "anchor-user"));
    session.add_message(identified(
        Message::assistant(
            "run exact tools",
            Some(vec![
                call(
                    "anchor-call-one",
                    "Bash",
                    json!({"command":"printf exact-anchor"}),
                ),
                call(
                    "anchor-call-two",
                    "Read",
                    json!({"path":"/tmp/exact-anchor","offset":3}),
                ),
            ]),
        ),
        "anchor-call-message",
    ));
    session.add_message(identified(
        Message::tool_result("anchor-call-one", "exact first result"),
        "anchor-result-one",
    ));
    session.add_message(identified(
        Message::tool_result("anchor-call-two", "exact second result"),
        "anchor-result-two",
    ));
    session.add_message(identified(
        Message::assistant("anchor conclusion", None),
        "anchor-final",
    ));
    session.add_message(identified(
        Message::user("active neighbor request"),
        "after-user",
    ));
    session.add_message(identified(
        Message::assistant("active neighbor answer", None),
        "after-answer",
    ));
    session.add_message(identified(
        Message::user("current request must stay hidden"),
        "current-request",
    ));
    for (call_id, action, message_id, result_id, result) in [
        (
            "generated-search",
            "search_current",
            None,
            "generated-search-result",
            "GENERATED-SEARCH-EVIDENCE",
        ),
        (
            "generated-read",
            "read_current",
            None,
            "generated-read-result",
            "GENERATED-READ-EVIDENCE",
        ),
        (
            "generated-around",
            "read_around",
            Some("anchor-result-one"),
            "generated-around-result",
            "GENERATED-AROUND-EVIDENCE",
        ),
    ] {
        session.add_message(identified(
            Message::assistant("", Some(vec![history_call(call_id, action, message_id)])),
            &format!("{call_id}-message"),
        ));
        session.add_message(identified(Message::tool_result(call_id, result), result_id));
    }
    session.add_message(identified(
        Message::assistant(
            "",
            Some(vec![history_call(
                "current-around",
                "read_around",
                Some("anchor-result-one"),
            )]),
        ),
        "current-around-message",
    ));
    store.save_session(&session).await.unwrap();
    let before = serde_json::to_value(store.load_session(&session.id).await.unwrap().unwrap())
        .expect("serialize before read");

    let self_tool = SessionInspectorTool::self_only(store.clone(), store.clone());
    let args = json!({
        "action":"read_around",
        "message_id":"anchor-result-one",
        "before_turns":1,
        "after_turns":1,
        "max_chars":20000,
    });
    let result = completed(
        self_tool
            .invoke(args.clone(), context(&session.id, "current-around"))
            .await
            .unwrap(),
    );
    assert_eq!(result["available"], true);
    assert_eq!(result["complete"], true);
    assert_eq!(result["truncated"], false);
    assert_eq!(result["anchor_message_id"], "anchor-result-one");
    assert_eq!(result["anchor_turn_id"], "anchor-user");
    assert_eq!(result["returned_before_turn_count"], 1);
    assert_eq!(result["returned_after_turn_count"], 1);
    assert_eq!(result["returned_turn_count"], 3);
    assert_eq!(
        returned_message_ids(&result),
        vec![
            "before-user",
            "before-answer",
            "anchor-user",
            "anchor-call-message",
            "anchor-result-one",
            "anchor-result-two",
            "anchor-final",
            "after-user",
            "after-answer",
        ]
    );
    assert_eq!(result["turns"][0]["contains_archived"], true);
    assert_eq!(
        result["turns"][1]["messages"][1]["tool_calls"][0]["function"]["arguments"],
        json!({"command":"printf exact-anchor"}).to_string()
    );
    assert_eq!(
        result["turns"][1]["messages"][3]["content"],
        "exact second result"
    );
    for hidden in [
        "host context",
        "current request must stay hidden",
        "GENERATED-SEARCH-EVIDENCE",
        "GENERATED-READ-EVIDENCE",
        "GENERATED-AROUND-EVIDENCE",
        "current-around-message",
    ] {
        assert!(!result.to_string().contains(hidden), "leaked {hidden}");
    }

    let root_tool = SessionInspectorTool::new(store.clone(), store.clone());
    let root_result = completed(
        root_tool
            .invoke(args, context(&session.id, "current-around"))
            .await
            .unwrap(),
    );
    assert_eq!(root_result, result);

    let after = serde_json::to_value(store.load_session(&session.id).await.unwrap().unwrap())
        .expect("serialize after read");
    assert_eq!(after, before, "read_around must not mutate Session state");
}

#[tokio::test]
async fn unavailable_anchors_share_one_non_distinguishing_result() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap(),
    );
    let mut session = Session::new("around-unavailable-session", "test-model");
    session.add_message(identified(Message::system("system"), "system-anchor"));
    session.add_message(identified(Message::user("valid"), "valid-user"));
    session.add_message(identified(
        Message::assistant("valid answer", None),
        "valid-answer",
    ));
    session.add_message(identified(
        Message::user("malformed protocol turn"),
        "malformed-user",
    ));
    session.add_message(identified(
        Message::assistant(
            "incomplete",
            Some(vec![call(
                "missing-result",
                "Bash",
                json!({"command":"missing"}),
            )]),
        ),
        "incomplete-call-anchor",
    ));
    session.add_message(identified(
        Message::tool_result("orphan-call", "orphan"),
        "orphan-result-anchor",
    ));
    session.add_message(identified(
        Message::assistant("safe conclusion", None),
        "malformed-safe-final",
    ));
    session.add_message(identified(
        Message::assistant(
            "",
            Some(vec![history_call(
                "generated-around-call",
                "read_around",
                Some("valid-answer"),
            )]),
        ),
        "generated-around-call-message",
    ));
    session.add_message(identified(
        Message::tool_result("generated-around-call", "generated"),
        "generated-around-result-message",
    ));
    session.add_message(identified(
        Message::user("current"),
        "current-request-anchor",
    ));
    session.add_message(identified(
        Message::assistant(
            "",
            Some(vec![history_call(
                "current-around-call",
                "read_around",
                Some("valid-answer"),
            )]),
        ),
        "current-call-message-anchor",
    ));
    store.save_session(&session).await.unwrap();

    let mut other = Session::new("around-other-session", "test-model");
    other.add_message(identified(
        Message::user("other secret"),
        "cross-session-anchor",
    ));
    store.save_session(&other).await.unwrap();

    let tool = SessionInspectorTool::self_only(store.clone(), store);
    let mut expected = None;
    for anchor in [
        "missing-anchor",
        "cross-session-anchor",
        "system-anchor",
        "current-request-anchor",
        "current-call-message-anchor",
        "generated-around-call-message",
        "generated-around-result-message",
        "incomplete-call-anchor",
        "orphan-result-anchor",
    ] {
        let result = completed(
            tool.invoke(
                json!({"action":"read_around","message_id":anchor}),
                context(&session.id, "current-around-call"),
            )
            .await
            .unwrap(),
        );
        assert_eq!(result["available"], false);
        assert_eq!(result["unavailable_reason"], "message_unavailable");
        assert_eq!(result["turns"], json!([]));
        if let Some(expected) = expected.as_ref() {
            assert_eq!(&result, expected, "anchor {anchor} leaked a distinction");
        } else {
            expected = Some(result);
        }
    }

    let valid = completed(
        tool.invoke(
            json!({"action":"read_around","message_id":"valid-answer","before_turns":0,"after_turns":0}),
            context(&session.id, "current-around-call"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(valid["available"], true);
    assert_eq!(
        returned_message_ids(&valid),
        vec!["valid-user", "valid-answer"]
    );
}

#[tokio::test]
async fn read_around_enforces_defaults_limits_and_contiguous_character_budgets() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap(),
    );
    let mut session = Session::new("around-budget-session", "test-model");
    for (prefix, content) in [
        ("far-before", "a"),
        ("near-before", "b"),
        ("anchor", "c"),
        ("near-after", "d"),
        ("far-after", "e"),
    ] {
        session.add_message(identified(
            Message::user(content),
            &format!("{prefix}-user"),
        ));
        session.add_message(identified(
            Message::assistant(content, None),
            &format!("{prefix}-answer"),
        ));
    }
    session.add_message(identified(Message::user("current"), "budget-current"));
    session.add_message(identified(
        Message::assistant(
            "",
            Some(vec![history_call(
                "budget-around",
                "read_around",
                Some("anchor-answer"),
            )]),
        ),
        "budget-around-message",
    ));
    store.save_session(&session).await.unwrap();
    let tool = SessionInspectorTool::self_only(store.clone(), store);

    let defaults = completed(
        tool.invoke(
            json!({"action":"read_around","message_id":"anchor-answer"}),
            context(&session.id, "budget-around"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(defaults["before_turns"], 1);
    assert_eq!(defaults["after_turns"], 1);
    assert_eq!(defaults["max_chars"], 12000);
    assert_eq!(
        returned_message_ids(&defaults),
        vec![
            "near-before-user",
            "near-before-answer",
            "anchor-user",
            "anchor-answer",
            "near-after-user",
            "near-after-answer",
        ]
    );

    let bounded = completed(
        tool.invoke(
            json!({
                "action":"read_around",
                "message_id":"anchor-answer",
                "before_turns":2,
                "after_turns":2,
                "max_chars":6,
            }),
            context(&session.id, "budget-around"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(bounded["complete"], false);
    assert_eq!(bounded["truncated"], true);
    assert_eq!(bounded["truncation_reason"], "max_chars");
    assert_eq!(bounded["returned_before_turn_count"], 1);
    assert_eq!(bounded["returned_after_turn_count"], 1);
    assert_eq!(bounded["omitted_before_turn_count"], 1);
    assert_eq!(bounded["omitted_after_turn_count"], 1);
    assert_eq!(bounded["omitted_adjacent"].as_array().unwrap().len(), 2);
    assert_eq!(
        returned_message_ids(&bounded),
        vec![
            "near-before-user",
            "near-before-answer",
            "anchor-user",
            "anchor-answer",
            "near-after-user",
            "near-after-answer",
        ]
    );

    let tie_bounded = completed(
        tool.invoke(
            json!({
                "action":"read_around",
                "message_id":"anchor-answer",
                "before_turns":2,
                "after_turns":2,
                "max_chars":4,
            }),
            context(&session.id, "budget-around"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(tie_bounded["returned_before_turn_count"], 1);
    assert_eq!(tie_bounded["returned_after_turn_count"], 0);
    assert_eq!(tie_bounded["omitted_before_turn_count"], 1);
    assert_eq!(tie_bounded["omitted_after_turn_count"], 2);
    assert_eq!(tie_bounded["omitted_adjacent"][0]["side"], "after");
    assert_eq!(
        tie_bounded["omitted_adjacent"][0]["nearest_omitted_distance"],
        1
    );
    assert_eq!(tie_bounded["omitted_adjacent"][1]["side"], "before");
    assert_eq!(
        returned_message_ids(&tie_bounded),
        vec![
            "near-before-user",
            "near-before-answer",
            "anchor-user",
            "anchor-answer",
        ]
    );

    let anchor_only = completed(
        tool.invoke(
            json!({"action":"read_around","message_id":"anchor-answer","before_turns":0,"after_turns":0}),
            context(&session.id, "budget-around"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(anchor_only["complete"], true);
    assert_eq!(
        returned_message_ids(&anchor_only),
        vec!["anchor-user", "anchor-answer"]
    );

    let oversized = completed(
        tool.invoke(
            json!({"action":"read_around","message_id":"anchor-answer","max_chars":1}),
            context(&session.id, "budget-around"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(oversized["available"], true);
    assert_eq!(oversized["returned_turn_count"], 0);
    assert_eq!(oversized["turns"], json!([]));
    assert_eq!(oversized["truncation_reason"], "anchor_exceeds_max_chars");
    assert_eq!(oversized["oversized_anchor"]["required_chars"], 2);

    for invalid in [
        json!({"action":"read_around","message_id":"anchor-answer","before_turns":6}),
        json!({"action":"read_around","message_id":"anchor-answer","after_turns":6}),
        json!({"action":"read_around","message_id":"anchor-answer","max_chars":0}),
        json!({"action":"read_around","message_id":"anchor-answer","max_chars":20001}),
        json!({"action":"read_around","message_id":""}),
    ] {
        assert!(matches!(
            tool.invoke(invalid, context(&session.id, "budget-around"))
                .await,
            Err(ToolError::InvalidArguments(_))
        ));
    }
}

#[tokio::test]
async fn read_around_never_splits_anchor_or_adjacent_turns_at_the_message_cap() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SessionStoreV2::new(home.path().to_path_buf())
            .await
            .unwrap(),
    );

    let mut oversized = Session::new("around-oversized-message-session", "test-model");
    oversized.add_message(identified(
        Message::user("oversized"),
        "oversized-anchor-user",
    ));
    for index in 0..100 {
        oversized.add_message(identified(
            Message::assistant("", None),
            &format!("oversized-anchor-message-{index}"),
        ));
    }
    oversized.add_message(identified(Message::user("current"), "oversized-current"));
    oversized.add_message(identified(
        Message::assistant(
            "",
            Some(vec![history_call(
                "oversized-around",
                "read_around",
                Some("oversized-anchor-user"),
            )]),
        ),
        "oversized-around-message",
    ));
    store.save_session(&oversized).await.unwrap();
    let tool = SessionInspectorTool::self_only(store.clone(), store.clone());
    let anchor_oversized = completed(
        tool.invoke(
            json!({"action":"read_around","message_id":"oversized-anchor-user","max_chars":20000}),
            context(&oversized.id, "oversized-around"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(anchor_oversized["returned_message_count"], 0);
    assert_eq!(anchor_oversized["turns"], json!([]));
    assert_eq!(
        anchor_oversized["truncation_reason"],
        "anchor_exceeds_max_messages"
    );
    assert_eq!(
        anchor_oversized["oversized_anchor"]["required_messages"],
        101
    );

    let mut adjacent = Session::new("around-adjacent-message-session", "test-model");
    adjacent.add_message(identified(Message::user("before"), "large-before-user"));
    for index in 0..98 {
        adjacent.add_message(identified(
            Message::assistant("", None),
            &format!("large-before-message-{index}"),
        ));
    }
    adjacent.add_message(identified(Message::user("a"), "small-anchor-user"));
    adjacent.add_message(identified(
        Message::assistant("a", None),
        "small-anchor-answer",
    ));
    adjacent.add_message(identified(Message::user("current"), "adjacent-current"));
    adjacent.add_message(identified(
        Message::assistant(
            "",
            Some(vec![history_call(
                "adjacent-around",
                "read_around",
                Some("small-anchor-answer"),
            )]),
        ),
        "adjacent-around-message",
    ));
    store.save_session(&adjacent).await.unwrap();

    let adjacent_bounded = completed(
        tool.invoke(
            json!({
                "action":"read_around",
                "message_id":"small-anchor-answer",
                "before_turns":1,
                "after_turns":0,
                "max_chars":20000,
            }),
            context(&adjacent.id, "adjacent-around"),
        )
        .await
        .unwrap(),
    );
    assert_eq!(adjacent_bounded["truncation_reason"], "max_messages");
    assert_eq!(adjacent_bounded["omitted_before_turn_count"], 1);
    assert_eq!(adjacent_bounded["returned_message_count"], 2);
    assert_eq!(
        returned_message_ids(&adjacent_bounded),
        vec!["small-anchor-user", "small-anchor-answer"]
    );
    assert_eq!(
        adjacent_bounded["omitted_adjacent"][0]["turn_required_messages"],
        99
    );
}
