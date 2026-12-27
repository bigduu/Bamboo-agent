use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bamboo_agent_core::tools::{ToolCall, ToolError, ToolExecutor, ToolResult, ToolSchema};
use bamboo_agent_core::{AgentError, AgentEvent, Message, Session};
use bamboo_domain::Storage;
use bamboo_storage::{LockedSessionStore, SessionStoreV2};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer};

use super::tests::{
    canonical_usage_pipeline_config, e2e_loop_state, mock_completion_sse, mock_messages_completion,
    OutputLimitExecutor,
};

struct ReadProbe {
    home: PathBuf,
    calls: Mutex<Vec<String>>,
    before_execution: Mutex<Vec<Session>>,
}

#[async_trait::async_trait]
impl ToolExecutor for ReadProbe {
    async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
        let store = SessionStoreV2::new(self.home.clone()).await.unwrap();
        let disk = store.load_session("checkpoint").await.unwrap().unwrap();
        self.before_execution.lock().unwrap().push(disk);
        self.calls.lock().unwrap().push(call.id.clone());
        Ok(ToolResult::text(true, "fixture result"))
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        let mut schemas = OutputLimitExecutor::default().list_tools();
        schemas[0].function.name = "Read".into();
        schemas
    }
}

fn assert_checkpoint(session: &Session, rejected: bool, valid: &[&str]) {
    let calls: Vec<_> = session
        .messages
        .iter()
        .filter_map(|m| m.tool_calls.as_ref())
        .flatten()
        .collect();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.id.as_str())
            .collect::<Vec<_>>(),
        valid
    );
    assert!(!session
        .messages
        .iter()
        .any(|m| m.tool_call_id.as_deref() == Some("broken")));
    let failures: Vec<_> = session
        .messages
        .iter()
        .filter_map(|m| m.metadata.as_ref())
        .filter_map(|meta| meta.get("invalid_tool_calls"))
        .filter_map(Value::as_array)
        .flatten()
        .collect();
    if rejected {
        assert_eq!(failures.len(), 1);
        assert_eq!(
            failures[0],
            &json!({"id":"broken", "name":"Read", "reason":"invalid_arguments"})
        );
        let notice = session
            .messages
            .iter()
            .find(|m| {
                m.metadata
                    .as_ref()
                    .is_some_and(|meta| meta["runtime_kind"] == "invalid_tool_calls")
            })
            .unwrap();
        assert_eq!(notice.role, bamboo_agent_core::Role::User);
        assert_eq!(notice.metadata.as_ref().unwrap()["hidden_from_ui"], true);
        assert!(notice
            .content
            .contains("Invalid JSON arguments for tool 'Read'"));
    } else {
        assert!(failures.is_empty());
    }
}

fn assert_summary_retains_retry_context(session: &Session) {
    let original = session
        .messages
        .iter()
        .find(|m| m.content == "original")
        .unwrap();
    let notice = session
        .messages
        .iter()
        .find(|m| {
            m.metadata.as_ref().is_some_and(|meta| {
                meta["runtime_kind"] == bamboo_domain::INVALID_TOOL_CALLS_RUNTIME_KIND
            })
        })
        .unwrap();
    let archive = bamboo_domain::message_summary_archive_message_ids(session).unwrap();
    assert!(!archive.contains(original.id.as_str()));
    assert!(!archive.contains(notice.id.as_str()));
    let mut later = session.clone();
    later.add_message(Message::user("a new request"));
    let archive = bamboo_domain::message_summary_archive_message_ids(&later).unwrap();
    assert!(archive.contains(original.id.as_str()));
    assert!(archive.contains(notice.id.as_str()));
}

#[tokio::test]
async fn responses_replays_the_clean_checkpoint_after_an_irrecoverable_call() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(dir.path().into()).await.unwrap());
    let tools = Arc::new(ReadProbe {
        home: dir.path().into(),
        calls: Mutex::default(),
        before_execution: Mutex::default(),
    });
    let server = MockServer::start().await;
    let item = json!({"id":"fc_broken","type":"function_call","call_id":"broken","name":"Read","arguments":"{"});
    Mock::given(method("POST")).and(path("/responses"))
        .respond_with(mock_completion_sse(&[
            json!({"type":"response.completed","response":{"id":"resp_broken","status":"completed","output":[item],"usage":{"input_tokens":10,"output_tokens":3}}}),
        ]))
        .with_priority(1).up_to_n_times(1).expect(1).mount(&server).await;
    Mock::given(method("POST")).and(path("/responses"))
        .respond_with(mock_completion_sse(&[
            json!({"type":"response.output_text.delta","item_id":"msg_done","delta":"Done."}),
            json!({"type":"response.completed","response":{"id":"resp_done","status":"completed","output":[],"usage":{"input_tokens":20,"output_tokens":2}}}),
        ]))
        .with_priority(2).expect(1).mount(&server).await;
    let llm = bamboo_llm::OpenAIProvider::new("fixture")
        .with_base_url(server.uri())
        .with_responses_only_models(vec!["model".into()])
        .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
    let mut session = Session::new("checkpoint", "model");
    session
        .metadata
        .insert("responses.previous_response_id".into(), "resp_prior".into());
    session.add_message(Message::user("original"));
    store.save_session(&session).await.unwrap();
    let mut config = canonical_usage_pipeline_config();
    config.app_data_dir = Some(dir.path().into());
    config.persistence = Some(Arc::new(LockedSessionStore::new(store)));
    config.run_budget.max_rounds = Some(3);
    let (tx, _rx) = tokio::sync::mpsc::channel(256);
    let mut state = e2e_loop_state(&session.id);
    assert!(super::run_pipeline(
        &mut session,
        &tx,
        Arc::new(llm),
        tools.clone(),
        &CancellationToken::new(),
        &mut config,
        &mut state
    )
    .await
    .unwrap());
    assert!(tools.calls.lock().unwrap().is_empty());
    let cold = SessionStoreV2::new(dir.path().into())
        .await
        .unwrap()
        .load_session("checkpoint")
        .await
        .unwrap()
        .unwrap();
    assert_checkpoint(&cold, true, &[]);
    assert_summary_retains_retry_context(&cold);
    assert!(!cold.metadata.contains_key("responses.previous_response_id"));
    let requests = server.received_requests().await.unwrap();
    let next: Value = requests[1].body_json().unwrap();
    assert_eq!(next["store"], false);
    assert!(next.get("previous_response_id").is_none());
    let input = next["input"].as_array().unwrap();
    assert!(input
        .iter()
        .all(|item| item["type"] != "function_call" && item["type"] != "function_call_output"));
    assert!(next["input"]
        .to_string()
        .contains("Invalid JSON arguments for tool 'Read'"));
}

#[tokio::test]
async fn normal_tool_checkpoint_preserves_failure_and_executes_only_usable_siblings() {
    let incomplete_string = |length: usize| {
        let prefix = r#"{"path":"fixture","reasoning":""#;
        format!("{prefix}{}", "x".repeat(length - prefix.len()))
    };
    let truncated_776 = incomplete_string(776);
    let truncated_814 = incomplete_string(814);
    let complete_long = json!({"path": "complete".repeat(110)}).to_string();
    for (case, inputs, valid, rejected) in [
        ("malformed", vec![("broken", "{")], vec![], true),
        (
            "mixed",
            vec![
                ("zero", "{}"),
                ("broken", "{"),
                ("complete", r#"{"path":"fixture"}"#),
            ],
            vec!["zero", "complete"],
            true,
        ),
        (
            "truncated_string",
            vec![("broken", truncated_776.as_str())],
            vec![],
            true,
        ),
        (
            "mixed_long",
            vec![
                ("broken", truncated_814.as_str()),
                ("complete_long", complete_long.as_str()),
            ],
            vec!["complete_long"],
            true,
        ),
        (
            "repaired",
            vec![("repaired", r#"{"path":"fixture""#)],
            vec!["repaired"],
            false,
        ),
        (
            "one_call_budget",
            vec![("broken", "{"), ("budgeted", "{}")],
            vec!["budgeted"],
            true,
        ),
        ("max_tokens", vec![("broken", "{")], vec![], false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(SessionStoreV2::new(dir.path().into()).await.unwrap());
        let tools = Arc::new(ReadProbe {
            home: dir.path().into(),
            calls: Mutex::default(),
            before_execution: Mutex::default(),
        });
        let server = MockServer::start().await;
        let mut events =
            vec![json!({"type":"message_start","message":{"usage":{"input_tokens":31}}})];
        for (index, (id, args)) in inputs.iter().enumerate() {
            let (first, rest) = args.split_at(args.floor_char_boundary(args.len() / 2));
            events.extend([
                json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":id,"name":"Read","input":{}}}),
                json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":first}}),
                json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":rest}}),
                json!({"type":"content_block_stop","index":index}),
            ]);
        }
        let limited = case == "max_tokens";
        let reason = if limited { "max_tokens" } else { "tool_use" };
        events.extend([
            json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":7}}),
            json!({"type":"message_stop"}),
        ]);
        Mock::given(method("POST"))
            .and(path("/messages"))
            .respond_with(mock_completion_sse(&events))
            .with_priority(1)
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/messages"))
            .respond_with(mock_messages_completion(
                json!({"type":"text","text":""}),
                json!({"type":"text_delta","text":"Done."}),
                "end_turn",
                Some(3),
            ))
            .with_priority(2)
            .expect(u64::from(!limited))
            .mount(&server)
            .await;
        let provider = bamboo_llm::AnthropicProvider::new("fixture")
            .with_max_tokens(256)
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap());
        let mut config = canonical_usage_pipeline_config();
        let one_call_budget = case == "one_call_budget";
        if one_call_budget {
            config.max_tool_calls_per_round = 1;
        }
        config.app_data_dir = Some(dir.path().into());
        config.persistence = Some(Arc::new(LockedSessionStore::new(store.clone())));
        config.run_budget.max_rounds = Some(if limited { 1 } else { 3 });
        let mut session = Session::new("checkpoint", "fixture-model");
        session.add_message(Message::user("original"));
        store.save_session(&session).await.unwrap();
        let mut state = e2e_loop_state(&session.id);
        let (tx, mut rx) = tokio::sync::mpsc::channel(256);
        let result = super::run_pipeline(
            &mut session,
            &tx,
            Arc::new(provider),
            tools.clone(),
            &CancellationToken::new(),
            &mut config,
            &mut state,
        )
        .await;
        if limited {
            assert!(
                matches!(
                    result,
                    Err(AgentError::OutputTokenLimit {
                        finish_reason: "max_tokens",
                        ..
                    })
                ),
                "{result:?}"
            );
        } else {
            assert!(result.unwrap(), "{case}");
        }
        let cold = SessionStoreV2::new(dir.path().into())
            .await
            .unwrap()
            .load_session("checkpoint")
            .await
            .unwrap()
            .unwrap();
        assert_checkpoint(&cold, rejected, &valid);
        if case == "mixed_long" {
            let call = cold
                .messages
                .iter()
                .filter_map(|message| message.tool_calls.as_ref())
                .flatten()
                .find(|call| call.id == "complete_long")
                .expect("complete sibling is present in the cold checkpoint");
            assert_eq!(call.function.arguments, complete_long);
        }
        if rejected {
            assert_summary_retains_retry_context(&cold);
        }
        for before in tools.before_execution.lock().unwrap().iter() {
            assert_checkpoint(before, rejected, &valid);
        }
        let mut started = Vec::new();
        let mut errors = Vec::new();
        while let Ok(event) = rx.try_recv() {
            match event {
                AgentEvent::ToolStart { tool_call_id, .. } => started.push(tool_call_id),
                AgentEvent::ToolError { tool_call_id, .. } => errors.push(tool_call_id),
                _ => {}
            }
        }
        started.sort();
        let mut expected = if one_call_budget {
            vec![]
        } else {
            valid.clone()
        };
        expected.sort();
        let mut executed = tools.calls.lock().unwrap().clone();
        executed.sort();
        assert_eq!(started, expected, "{case}");
        assert_eq!(executed, expected, "{case}");
        assert_eq!(
            errors,
            if one_call_budget {
                vec!["broken", "budgeted"]
            } else if rejected {
                vec!["broken"]
            } else {
                vec![]
            },
            "{case}"
        );
        if one_call_budget {
            assert!(cold
                .messages
                .iter()
                .any(|m| m.tool_call_id.as_deref() == Some("budgeted")
                    && m.tool_success == Some(false)
                    && m.content.contains("per-round tool call limit (1)")));
        }
        if rejected {
            let report = std::fs::read_to_string(dir.path().join("tool_errors.jsonl")).unwrap();
            let records: Vec<Value> = report
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let reported: Vec<_> = records
                .iter()
                .map(|r| r["tool_call_id"].as_str().unwrap())
                .collect();
            assert_eq!(reported, errors);
            assert!(records.iter().all(|r| r["error_kind"] == "hard"));
            assert_eq!(records[0]["error_signature"], "invalid_json", "{case}");
            if one_call_budget {
                assert_eq!(records[1]["error_signature"], "policy_blocked");
            }
        }
        if !limited {
            let requests = server.received_requests().await.unwrap();
            let next: Value = requests[1].body_json().unwrap();
            let wire = &next["messages"];
            assert!(
                wire.as_array().unwrap().iter().all(|message| {
                    match &message["content"] {
                        Value::String(text) => !text.trim().is_empty(),
                        Value::Array(blocks) => {
                            !blocks.is_empty()
                                && blocks.iter().all(|block| {
                                    block["type"] != "text"
                                        || block["text"]
                                            .as_str()
                                            .is_some_and(|s| !s.trim().is_empty())
                                })
                        }
                        _ => false,
                    }
                }),
                "{case}: Messages cannot replay an empty turn"
            );
            assert_eq!(
                wire.as_array().unwrap().last().unwrap()["role"],
                "user",
                "{case}: ordinary tool recovery must end in a user turn"
            );
            let blocks: Vec<_> = wire
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|m| m["content"].as_array().into_iter().flatten())
                .collect();
            assert!(!blocks
                .iter()
                .any(|b| b["type"] == "tool_use" && b["id"] == "broken"
                    || b["type"] == "tool_result" && b["tool_use_id"] == "broken"));
            assert_eq!(
                blocks.iter().filter(|b| b["type"] == "tool_use").count(),
                valid.len()
            );
            assert_eq!(
                blocks.iter().filter(|b| b["type"] == "tool_result").count(),
                valid.len()
            );
            assert_eq!(
                wire.to_string()
                    .contains("Invalid JSON arguments for tool 'Read'"),
                rejected
            );
        }
    }
}
