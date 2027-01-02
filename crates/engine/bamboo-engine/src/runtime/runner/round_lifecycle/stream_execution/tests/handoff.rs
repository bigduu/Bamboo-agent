use super::*;
use bamboo_domain::{RootActorRuntimeWrite, SessionMessageEnvelope};
use serde_json::json;

struct Checkpoint(RootActorRuntimeWrite);

#[async_trait]
impl bamboo_domain::RuntimeSessionPersistence for Checkpoint {
    fn root_actor_writer(&self) -> Option<RootActorRuntimeWrite> {
        Some(self.0.clone())
    }
    async fn save_runtime_session(&self, _: &mut Session) -> std::io::Result<()> {
        Ok(())
    }
}

fn fixture(
    reported: bool,
) -> (
    Session,
    crate::runtime::config::AgentLoopConfig,
    Vec<ToolSchema>,
) {
    let mut root = team_timing::fixture();
    root.set_root_orchestration_prompt_enabled(true);
    if !reported {
        root.messages.pop();
        *root.session_inbox_admission_mut() = Default::default();
        let input = SessionMessageEnvelope::user_input(&root.id, "Trace both branches");
        root.messages[0] = input.to_provider_message().unwrap();
        root.session_inbox_admission_mut().record(input.id, 1);
    }
    let mut config = test_config("system");
    config.persistence = Some(Arc::new(Checkpoint(RootActorRuntimeWrite {
        fence: bamboo_domain::ActorActivationFence {
            schema_version: bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION,
            actor_id: root.id.clone(),
            activation_id: "activation".into(),
            attempt: 1,
            run_id: "run".into(),
            lease_owner: "host".into(),
            lease_epoch: 1,
        },
        created_at: root.created_at,
        conversation_generation: root.conversation_generation_observation(),
    })));
    let tools = vec![provider_visible_schema(
        "Read",
        "read",
        json!({"properties":{"file_path":{"type":"string"}}}),
    )];
    (root, config, tools)
}

async fn request(
    root: &mut Session,
    config: &crate::runtime::config::AgentLoopConfig,
    tools: &[ToolSchema],
) -> Arc<MockLlmProvider> {
    stream(root, config, tools, vec![LLMChunk::Done]).await.0
}

async fn stream(
    root: &mut Session,
    config: &crate::runtime::config::AgentLoopConfig,
    tools: &[ToolSchema],
    chunks: Vec<LLMChunk>,
) -> (
    Arc<MockLlmProvider>,
    crate::runtime::stream::handler::StreamHandlingOutput,
) {
    let prepared = browser_history_prepared(root);
    let llm = mock_llm(chunks);
    let provider: Arc<dyn LLMProvider> = llm.clone();
    let (event_tx, _rx) = mpsc::channel(16);
    let (output, ..) = execute_llm_stream(
        root,
        config,
        &provider,
        &prepared,
        tools,
        &LlmStreamFrame {
            event_tx: &event_tx,
            cancel_token: &CancellationToken::new(),
            session_id: "parent",
            model: "test-model",
            provider_name: None,
            provider_type: None,
            reasoning_effort: None,
            output_limit_recovery: None,
            budget: &TokenBudget::new(400_000, 128, Default::default()),
            observation_progress_hint: None,
            prompt_memory_exposure: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(root.messages, prepared.messages);
    (llm, output)
}

#[tokio::test]
async fn dispatch_and_admitted_report_reach_the_next_provider_request() {
    let _lock = isolate_prompt_safe_env_cache().await;
    for (reported, prior, local_read, marker) in [
        (false, false, false, "[Input ownership]"),
        (true, false, false, "[Member findings]"),
        (false, true, false, "[Input ownership]"),
        (true, true, false, "[Member findings]"),
        (false, false, true, "[Input ownership]"),
        (true, false, true, "[Member findings]"),
        (true, true, true, "[Member findings]"),
    ] {
        let (mut root, config, tools) = fixture(reported);
        if prior {
            let actor = serde_json::from_str::<serde_json::Value>(&root.messages[2].content)
                .unwrap()["actor_id"]
                .clone();
            root.messages[1].tool_calls.as_mut().unwrap()[0]
                .function
                .arguments = json!({
                "intent":"chat", "target":"prior/0123456789abcdef", "message":"private-assignment"
            })
            .to_string();
            root.messages[2].content = json!({
                "actor_id":actor, "observed_status":"queued", "delivery_message_id":"private-id"
            })
            .to_string();
        }
        if local_read {
            root.messages[1]
                .tool_calls
                .as_mut()
                .unwrap()
                .push(ToolCall::function(
                    "local",
                    "Read",
                    json!({"file_path":"/private-entry.py"}).to_string(),
                ));
            let mut read = Message::tool_result("local", "from private-dependency import value");
            read.metadata = Some(json!({"tool_name":"Read","success":true}));
            root.messages.insert(3, read);
        }
        let llm = request(&mut root, &config, &tools).await;
        let body = llm.requested_responses_body.lock().unwrap().take().unwrap();
        assert_eq!(
            body["input"].to_string().matches(marker).count(),
            1,
            "{marker}"
        );
        let wire = llm.requested_messages.lock().unwrap();
        let note = wire
            .iter()
            .find(|row| row.content.contains(marker))
            .unwrap();
        assert!(!note.content.contains("private-"));
        assert!(!note.content.contains("prior/"));
        assert!(note.content.contains("required checks"));
        assert_eq!(
            note.content.contains("If covered, answer now."),
            reported && local_read
        );
        assert!(!note.content.contains("Last turn"));
        assert_eq!(
            note.content.contains("Never guess paths"),
            reported && local_read
        );
    }
}

fn read(root: &mut Session, id: &str, path: &str) {
    root.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Read".into(),
                arguments: json!({"file_path":path}).to_string(),
            },
        }]),
    ));
    let mut result = Message::tool_result(id, "private-answer");
    result.metadata = Some(json!({"tool_name":"Read","success":true}));
    root.add_message(result);
}

// Use a second sealed completion, with its own source, after a new Human
// message. Nothing from the first assignment is a path in the new one.
fn next_report(root: &mut Session) {
    after_answer(root, Message::assistant("private-previous-answer", None));
}

fn after_answer(root: &mut Session, answer: Message) {
    root.add_message(answer);
    let input = SessionMessageEnvelope::user_input(&root.id, "Next request");
    root.add_message(input.to_provider_message().unwrap());
    root.session_inbox_admission_mut().record(input.id, 3);
    let mut next = crate::session_app::child_completion_coordinator::read_notice_parent(
        "private-next-answer",
        true,
        0,
    );
    let report = next.messages.pop().unwrap();
    let meta = report.metadata.as_ref().unwrap();
    let actor = &meta["child_session_id"];
    let chat = json!({"target":actor,"message":"Check the next branch"});
    root.add_message(Message::assistant(
        "",
        Some(vec![ToolCall::function(
            "next",
            "SubAgent",
            chat.to_string(),
        )]),
    ));
    let receipt =
        json!({"actor_id":actor,"observed_status":"queued","delivery_message_id":"next-receipt"});
    let mut result = Message::tool_result("next", receipt.to_string());
    result.metadata = Some(json!({"tool_name":"SubAgent","success":true}));
    root.add_message(result);
    read(root, "own", "local");
    root.session_inbox_admission_mut().record(
        serde_json::from_value(meta["session_message"]["id"].clone()).unwrap(),
        4,
    );
    root.add_message(report);
}

async fn measured_turn(
    cached: Option<u64>,
    created: Option<u64>,
) -> (
    Session,
    crate::runtime::config::AgentLoopConfig,
    Vec<ToolSchema>,
) {
    let (mut root, mut config, tools) = fixture(true);
    read(&mut root, "earlier", "private-assignment");
    let sessions = crate::SessionCache::default();
    sessions.publish(root.clone());
    config.session_model_router = Some(Arc::new(crate::runtime::config::SessionModelRouter {
        config: Default::default(),
        registry: Arc::new(bamboo_llm::ProviderRegistry::new(
            Default::default(),
            "test".into(),
        )),
        sessions,
    }));
    let chunks = vec![
        LLMChunk::Token("private-previous-answer".into()),
        LLMChunk::ProviderUsage {
            input_tokens: Some(10_000),
            output_tokens: Some(12),
            total_tokens: Some(10_012),
            reasoning_tokens: None,
            cache_creation_input_tokens: created,
            cache_read_input_tokens: cached,
            cache_write_input_tokens: None,
        },
        LLMChunk::Done,
    ];
    let (_, output) = stream(&mut root, &config, &tools, chunks).await;
    let answer = output
        .visible_message
        .unwrap()
        .apply_to(Message::assistant(output.content, None));
    after_answer(&mut root, answer);
    config
        .session_model_router
        .as_ref()
        .unwrap()
        .sessions
        .publish(root.clone());
    (root, config, tools)
}

#[tokio::test]
async fn metered_handoff_distinguishes_a_reply_from_an_outstanding_owner_on_wire() {
    let _lock = isolate_prompt_safe_env_cache().await;
    let (mut root, config, tools) = measured_turn(Some(9488), Some(10)).await;
    for pending in [false, true] {
        if pending {
            root.messages.pop();
            *root.session_inbox_admission_mut() = Default::default();
            for (i, sequence) in [(0, 1), (3, 2), (7, 3)] {
                let id = root.messages[i].metadata_value("session_message").unwrap()["id"].clone();
                root.session_inbox_admission_mut()
                    .record(serde_json::from_value(id).unwrap(), sequence);
            }
        }
        let llm = request(&mut root, &config, &tools).await;
        let body = llm.requested_responses_body.lock().unwrap().take().unwrap();
        let marker = "Last answer call: 512 input tokens missed cache";
        assert_eq!(body["input"].to_string().matches(marker).count(), 1);
        let wire = llm.requested_messages.lock().unwrap();
        let note = &wire
            .iter()
            .find(|m| m.content.contains(marker))
            .unwrap()
            .content;
        assert_eq!(note.contains("No reply yet"), pending);
        assert_eq!(note.contains("If covered, answer now."), !pending);
        assert_eq!(note.contains("unverified"), !pending);
        assert!(note.contains("required checks") && note.len() <= 280);
        assert!(!note.contains("private-") && !note.contains("10000"));
        assert!(!serde_json::to_string(&root).unwrap().contains(marker));
    }
}

#[tokio::test]
async fn metered_handoff_never_guesses_missing_or_inconsistent_cache_usage() {
    let _lock = isolate_prompt_safe_env_cache().await;
    for (hits, writes, expected) in [
        (None, None, false),
        (Some(10_001), None, false),
        (Some(9_488), Some(513), false),
        (Some(9_489), None, false),
        (Some(0), None, true),
    ] {
        let (root, config, tools) = measured_turn(hits, writes).await;
        let note =
            super::super::handoff::advice(&root, &config, &browser_history_prepared(&root), &tools)
                .unwrap();
        assert_eq!(note.contains("Last answer call:"), expected);
        assert_eq!(note.contains("Last turn you read"), !expected);
    }
}

#[tokio::test]
async fn metered_handoff_binds_the_observation_to_the_original_answer_and_turn() {
    let _lock = isolate_prompt_safe_env_cache().await;
    let (root, config, tools) = measured_turn(Some(9_000), None).await;
    let hint = |session: &Session| {
        super::super::handoff::advice(session, &config, &browser_history_prepared(session), &tools)
            .unwrap()
    };
    assert!(hint(&root).contains("Last answer call: 1000"));
    for case in ["answer", "identity", "read", "generation", "evicted"] {
        let mut changed = root.clone();
        match case {
            "answer" => changed.messages[6].content.push('!'),
            "identity" => changed.messages[6].id.push('0'),
            "read" => changed.messages[5].content.push('!'),
            "generation" => changed.root_tool_authority_revision += 1,
            _ => {
                config
                    .session_model_router
                    .as_ref()
                    .unwrap()
                    .sessions
                    .remove(&root.id);
            }
        }
        assert!(hint(&changed).contains("Last turn you read"), "{case}");
    }
}

#[tokio::test]
async fn previous_assignment_read_only_changes_the_next_merge_decision() {
    let _lock = isolate_prompt_safe_env_cache().await;
    let (mut root, config, tools) = fixture(true);
    read(&mut root, "earlier", "private-assignment");
    read(&mut root, "later", "unrelated");
    next_report(&mut root);
    let llm = request(&mut root, &config, &tools).await;
    let body = llm.requested_responses_body.lock().unwrap().take().unwrap();
    assert_eq!(
        body["input"]
            .to_string()
            .matches("[Member findings]")
            .count(),
        1
    );
    let wire = llm.requested_messages.lock().unwrap();
    let note = &wire
        .iter()
        .find(|row| row.content.starts_with("[Member findings]"))
        .unwrap()
        .content;
    assert!(note.contains("Last turn you read a path"));
    assert!(note.contains("unverified") && note.contains("If covered, answer now."));
    assert!(note.contains("required checks") && note.contains("Never guess paths"));
    assert!(!note.contains("private-") && note.len() <= 280);
    assert!(!serde_json::to_string(&root)
        .unwrap()
        .contains("Last turn you read"));
    read(&mut root, "after", "additional");
    let hint =
        super::super::handoff::advice(&root, &config, &browser_history_prepared(&root), &tools)
            .unwrap();
    assert!(hint.starts_with("[Delta review]") && !hint.contains("Last turn"));
}

#[test]
fn uncertain_history_keeps_the_current_decision_only() {
    for case in [
        "nonmatch",
        "failed",
        "edited",
        "partial",
        "gap",
        "unadmitted",
        "intervening",
        "unpaired",
        "empty",
        "commentary",
        "truncated",
        "hidden",
        "omitted",
        "compressed",
        "write",
    ] {
        let (mut root, config, tools) = fixture(true);
        read(
            &mut root,
            "earlier",
            if case == "nonmatch" {
                "private-assignment-copy"
            } else {
                "private-assignment"
            },
        );
        next_report(&mut root);
        match case {
            "failed" => root.messages[5].tool_success = Some(false),
            "edited" => root.messages[3].content.push('!'),
            "partial" => {
                root.messages[3].metadata.as_mut().unwrap()["child_output_truncated"] = json!(true)
            }
            "gap" => {
                root.messages.remove(0);
            }
            "unadmitted" => {
                *root.session_inbox_admission_mut() = Default::default();
                for (index, sequence) in [(0, 1), (7, 3), (12, 4)] {
                    let id = root.messages[index].metadata.as_ref().unwrap()["session_message"]
                        ["id"]
                        .clone();
                    root.session_inbox_admission_mut()
                        .record(serde_json::from_value(id).unwrap(), sequence);
                }
            }
            "intervening" => {
                let row = SessionMessageEnvelope::user_input(&root.id, "unrelated");
                root.messages.insert(7, row.to_provider_message().unwrap());
                root.messages.insert(8, Message::assistant("done", None));
            }
            "unpaired" => root.messages[5].tool_call_id = None,
            "empty" => root.messages[6].content.clear(),
            "commentary" => {
                root.messages[6].phase = Some(bamboo_agent_core::MessagePhase::Commentary)
            }
            "truncated" => root.messages[6].metadata = Some(json!({"output_truncated":true})),
            "hidden" => root.messages[1].compressed = true,
            "write" => {
                root.messages[4].tool_calls.as_mut().unwrap()[0]
                    .function
                    .name = "Write".into();
                root.messages[5].metadata.as_mut().unwrap()["tool_name"] = json!("Write");
            }
            _ => {}
        }
        let mut prepared = browser_history_prepared(&root);
        if case == "omitted" {
            prepared.messages.remove(4);
        } else if case == "compressed" {
            prepared
                .compressed_message_ids
                .push(root.messages[2].id.clone());
        }
        let note = super::super::handoff::advice(&root, &config, &prepared, &tools).unwrap();
        assert!(!note.contains("Last turn"), "{case}");
        assert!(
            note.contains("If covered, answer now.") && note.len() <= 224,
            "{case}"
        );
    }
}

#[test]
fn an_unresolved_second_owner_keeps_the_existing_checks() {
    let (mut root, config, tools) = fixture(true);
    let report = root.messages.pop().unwrap();
    read(&mut root, "local", "private-path");
    let message = json!({"message":"Independent work"});
    let call = ToolCall::function("other", "SubAgent", message.to_string());
    root.add_message(Message::assistant("", Some(vec![call])));
    let receipt = json!({"actor_id":"another-owner","observed_status":"running_in_background"});
    let mut result = Message::tool_result("other", receipt.to_string());
    result.metadata = Some(json!({"tool_name":"SubAgent","success":true}));
    root.add_message(result);
    root.add_message(report);
    let note =
        super::super::handoff::advice(&root, &config, &browser_history_prepared(&root), &tools)
            .unwrap();
    assert!(note.starts_with("[Member findings]") && note.contains("Never guess paths"));
    assert!(!note.contains("answer now"));
}

#[tokio::test]
async fn owner_pending_is_ephemeral_and_only_after_the_first_separate_read_batch() {
    let _lock = isolate_prompt_safe_env_cache().await;
    let (mut root, config, tools) = fixture(false);
    for id in ["one", "two"] {
        read(&mut root, id, "/private-entry.py");
        let durable = root.messages.clone();
        let llm = request(&mut root, &config, &tools).await;
        assert_eq!(root.messages, durable);
        let wire = llm.requested_messages.lock().unwrap();
        let notes: Vec<_> = wire
            .iter()
            .filter(|msg| msg.content.contains("[Owner pending]"))
            .collect();
        assert_eq!(notes.len(), usize::from(id == "one"));
        for note in notes {
            assert!(note.content.contains("use only available waiting options"));
            assert!(note.content.contains("required checks"));
            assert!(!note.content.contains("private-"));
        }
    }
}

#[test]
fn owner_pending_requires_an_intact_assignment_and_read() {
    for case in [
        "ok",
        "failed",
        "empty",
        "repeat",
        "mismatch",
        "changed",
        "incomplete",
        "no_writer",
        "bad_path",
        "plan",
        "cancelled",
    ] {
        let (mut root, mut config, tools) = fixture(false);
        read(&mut root, "local", "/private/entry.py");
        match case {
            "failed" => root.messages[4].tool_success = Some(false),
            "empty" => root.messages[4].content.clear(),
            "repeat" => {
                root.messages[1].tool_calls.as_mut().unwrap()[0].id = "local".into();
                root.messages[2].tool_call_id = Some("local".into());
            }
            "mismatch" => root.messages[4].tool_call_id = Some("other".into()),
            "changed" => root.messages[2].metadata.as_mut().unwrap()["tool_name"] = json!("Read"),
            "incomplete" => root.messages[3]
                .tool_calls
                .as_mut()
                .unwrap()
                .push(ToolCall::function("missing", "Read", "{}")),
            "no_writer" => {
                config.persistence = None;
            }
            "bad_path" => {
                root.messages[3].tool_calls.as_mut().unwrap()[0]
                    .function
                    .arguments = "{}".into()
            }
            "plan" => config.permission_mode = Some(bamboo_domain::PermissionMode::Plan),
            "cancelled" => root.messages[2].tool_success = Some(false),
            _ => {}
        }
        let note =
            super::super::handoff::advice(&root, &config, &browser_history_prepared(&root), &tools);
        assert_eq!(note.is_some(), case == "ok", "{case}");
    }
}

#[tokio::test]
async fn fixed_report_survives_local_reads_without_repeating_the_same_review() {
    let _lock = isolate_prompt_safe_env_cache().await;
    let (mut root, config, tools) = fixture(true);
    // The fixed answer is the literal value returned by the local recheck.
    root.messages[1].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments =
        json!({"message":"Report the literal value of `private-assignment`"}).to_string();
    let report = root.messages[3].clone();
    for (id, path, expected) in [
        ("one", "local", true),
        ("two", "private-assignment-copy", false),
        ("three", "private-assignment", true),
        ("four", "private-assignment", false),
    ] {
        read(&mut root, id, path);
        let llm = request(&mut root, &config, &tools).await;
        assert_eq!(root.messages[3], report);
        let body = llm.requested_responses_body.lock().unwrap().take().unwrap();
        let input = body["input"].to_string();
        assert_eq!(
            input.matches("[Delta review]").count(),
            usize::from(expected),
            "{id}"
        );
        if expected {
            let wire = llm.requested_messages.lock().unwrap();
            let note = &wire
                .iter()
                .find(|row| row.content.contains("[Delta review]"))
                .unwrap()
                .content;
            assert_eq!(note.contains("mentioned"), id == "three");
            assert!(note.contains("unverified") && note.contains("required checks"));
            assert!(!note.contains("private-"));
        }
    }
}

#[test]
fn overlap_in_first_batch_is_a_single_decision_even_on_reuse() {
    let (mut root, config, tools) = fixture(true);
    let actor = root.messages[3].metadata.as_ref().unwrap()["child_session_id"].clone();
    root.messages[1].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments =
        json!({"intent":"chat","target":actor,"message":"查阅：private-assignment。"}).to_string();
    root.messages[2].content =
        json!({"actor_id":actor,"observed_status":"queued","delivery_message_id":"receipt"})
            .to_string();
    let hint = |session: &Session| {
        super::super::handoff::advice(session, &config, &browser_history_prepared(session), &tools)
    };
    read(&mut root, "one", "local");
    read(&mut root, "two", "private-assignment");
    let request = root.messages.remove(6);
    root.messages[4]
        .tool_calls
        .as_mut()
        .unwrap()
        .extend(request.tool_calls.unwrap());
    assert!(hint(&root).unwrap().contains("path mentioned"));
    read(&mut root, "three", "private-assignment");
    assert!(hint(&root).is_none());
}

#[test]
fn delta_review_requires_intact_read_only_progress() {
    let (root, config, tools) = fixture(true);
    let hint = |session: &Session| {
        super::super::handoff::advice(session, &config, &browser_history_prepared(session), &tools)
    };
    for case in [
        "write",
        "error",
        "wrong-id",
        "repeated-id",
        "ambiguous",
        "pending",
        "compressed",
        "new-input",
    ] {
        let mut session = root.clone();
        read(&mut session, "one", "local");
        match case {
            "write" => {
                session.messages[4].tool_calls.as_mut().unwrap()[0]
                    .function
                    .name = "Write".into();
                session.messages[5].metadata.as_mut().unwrap()["tool_name"] = "Write".into();
            }
            "error" => session.messages[5].tool_success = Some(false),
            "wrong-id" => session.messages[5].tool_call_id = Some("other".into()),
            "repeated-id" => {
                session.messages[4].tool_calls.as_mut().unwrap()[0].id = "two".into();
                session.messages[5].tool_call_id = Some("two".into());
            }
            "ambiguous" => {
                session.messages[4].tool_calls.as_mut().unwrap()[0]
                    .function
                    .arguments = r#"{"file_path":"local","file_path":"private-assignment"}"#.into()
            }
            "pending" => session.session_inbox_admission_mut().observe(3),
            "compressed" => session.messages[3].compressed = true,
            "new-input" => {
                let input = SessionMessageEnvelope::user_input(&session.id, "different request");
                session.add_message(input.to_provider_message().unwrap());
                session.session_inbox_admission_mut().record(input.id, 3);
            }
            _ => unreachable!(),
        }
        read(&mut session, "two", "private-assignment");
        assert!(hint(&session).is_none(), "{case}");
    }
}

#[test]
fn simultaneous_local_read_then_wait_resume_preserves_only_current_ownership() {
    let (mut root, config, tools) = fixture(true);
    let report = root.messages.pop().unwrap();
    let input = root.messages[0].metadata.as_ref().unwrap()["session_message"]["id"].clone();
    *root.session_inbox_admission_mut() = Default::default();
    root.session_inbox_admission_mut()
        .record(serde_json::from_value(input).unwrap(), 1);
    let call = |id: &str, name: &str, args: serde_json::Value| {
        ToolCall::function(id, name, args.to_string())
    };
    let receipt = |id: &str, name: &str| {
        let mut row = Message::tool_result(id, "{}");
        row.metadata = Some(json!({"tool_name":name,"success":true}));
        row
    };
    let hint = |root: &Session| {
        super::super::handoff::advice(root, &config, &browser_history_prepared(root), &tools)
    };
    root.messages[1].tool_calls.as_mut().unwrap().push(call(
        "local",
        "Read",
        json!({"file_path":"local"}),
    ));
    assert!(hint(&root).is_none());
    root.add_message(receipt("local", "Read"));
    assert!(hint(&root).unwrap().starts_with("[Input ownership]"));
    root.add_message(Message::assistant(
        "",
        Some(vec![call("wait", "SubAgent", json!({"intent":"wait"}))]),
    ));
    root.add_message(receipt("wait", "SubAgent"));
    assert!(hint(&root).is_none());
    let id = report.metadata.as_ref().unwrap()["session_message"]["id"].clone();
    root.session_inbox_admission_mut()
        .record(serde_json::from_value(id).unwrap(), 2);
    root.add_message(report);
    let advice = hint(&root).unwrap();
    assert!(advice.starts_with("[Member findings]"));
    assert!(advice.contains("unverified"));
    assert!(advice.contains("authorized path"));
    assert!(advice.contains("your own Read results"));
    assert!(advice.contains("Never guess paths"));
    assert!(
        super::super::handoff::advice(&root, &config, &browser_history_prepared(&root), &[])
            .is_none()
    );
    let mut next = root.clone();
    let input = SessionMessageEnvelope::user_input(&next.id, "New request");
    next.add_message(input.to_provider_message().unwrap());
    next.session_inbox_admission_mut().record(input.id, 3);
    assert!(hint(&next).is_none());

    // A failed local Read is not evidence of a path. Keep the ordinary
    // report reminder. An unpaired tool result suppresses the reminder.
    root.messages[3].tool_success = Some(false);
    assert!(!hint(&root).unwrap().contains("Never guess paths"));
    root.messages[3].tool_success = Some(true);
    root.messages[3].metadata.as_mut().unwrap()["success"] = false.into();
    assert!(!hint(&root).unwrap().contains("Never guess paths"));
    root.messages[3].tool_call_id = None;
    assert!(hint(&root).is_none());
}

#[test]
fn queued_reuse_requires_matching_target_and_delivery() {
    let (mut root, config, tools) = fixture(false);
    let hint = |root: &Session| {
        super::super::handoff::advice(root, &config, &browser_history_prepared(root), &tools)
    };
    root.messages[1].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments =
        json!({"intent":"chat","target":"worker","message":"new assignment"}).to_string();
    for (actor, delivery, ok) in [
        ("other", "id", false),
        ("worker", "", false),
        ("worker", "id", true),
    ] {
        root.messages[2].content =
            json!({"actor_id":actor,"observed_status":"queued","delivery_message_id":delivery})
                .to_string();
        assert_eq!(hint(&root).is_some(), ok);
    }
}

#[test]
fn skip_incomplete_stale_or_unrelated_receipts() {
    for case in [
        "disabled",
        "worker",
        "plan",
        "stale",
        "compressed",
        "no_writer",
        "failed",
        "unpaired",
        "truncated",
        "missing",
        "foreign",
        "pending",
        "later",
        "mismatch",
        "clipped",
        "duplicate",
    ] {
        let (mut root, mut config, tools) = fixture(true);
        let mut prepared = None;
        match case {
            "disabled" => root.set_root_orchestration_prompt_enabled(false),
            "worker" => config.capability_observations.project_worker = true,
            "plan" => config.permission_mode = Some(bamboo_domain::PermissionMode::Plan),
            "stale" => {
                let input = SessionMessageEnvelope::user_input(&root.id, "new");
                root.messages
                    .insert(3, input.to_provider_message().unwrap());
                root.session_inbox_admission_mut().record(input.id, 3);
            }
            "compressed" => root.messages[2].compressed = true,
            "no_writer" => config.persistence = None,
            "failed" => root.messages[2].tool_success = Some(false),
            "unpaired" => root.messages[2].tool_call_id = None,
            "truncated" => {
                root.messages[3].metadata.as_mut().unwrap()["child_output_truncated"] = true.into()
            }
            "missing" => *root.session_inbox_admission_mut() = Default::default(),
            "foreign" => {
                root.messages[2].content =
                    json!({"actor_id":"other","observed_status":"running_in_background"})
                        .to_string()
            }
            "pending" => root.session_inbox_admission_mut().observe(3),
            "later" => root.add_message(Message::assistant("done", None)),
            "mismatch" => root.messages[3].content.push('!'),
            "clipped" => {
                let mut p = browser_history_prepared(&root);
                p.messages.pop();
                prepared = Some(p);
            }
            "duplicate" => root.add_message(root.messages[3].clone()),
            _ => unreachable!(),
        }
        let prepared = prepared.unwrap_or_else(|| browser_history_prepared(&root));
        assert!(
            super::super::handoff::advice(&root, &config, &prepared, &tools).is_none(),
            "{case}"
        );
    }
}
