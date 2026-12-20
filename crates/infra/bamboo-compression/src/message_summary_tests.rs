use super::*;
use bamboo_domain::{FunctionCall, Role, ToolCall};

#[test]
fn dynamic_message_summary_caps_cumulative_source_to_available_context() {
    let mut session = Session::new("dynamic-message-summary", "test-model");
    session.add_message(Message::system("system"));
    session.add_message(Message::user("past request"));
    session.add_message(Message::assistant("past answer", None));
    session.add_message(Message::user("current request"));
    let mut summary = ConversationSummary::new("short existing summary", 100, 4);
    summary.represented_source_tokens = 500_000;
    session.conversation_summary = Some(summary);
    session
        .compression_events
        .push(event(CompressionEventKind::MessageSummary));

    let candidate = candidate(&session).expect("old history must fit by shortening its summary");
    assert!(candidate.target_summary_tokens > 0);
    assert!(candidate.target_summary_tokens < 100_000);
    assert!(candidate.projected_usage_after_percent <= 40.0);
    assert!(candidate.represented_source_tokens > 500_000);
    let plan = finalize_compression_candidate_plan(&session, candidate, "bounded summary".into())
        .expect("a small generated summary remains within the candidate budget");
    assert!(plan.summary_budget_clamped);
    assert!(plan.summary_budget_clamp_reason.is_some());
}

#[test]
fn dynamic_summary_caps_cumulative_source_and_preserves_represented_history() {
    let mut session = Session::new("dynamic-summary", "test-model");
    session.add_message(Message::system("system"));
    session.add_message(Message::user("past request"));
    session.add_message(Message::assistant("past detail", None));
    session.add_message(Message::assistant("another past detail", None));
    session.add_message(Message::user("current request"));
    let mut summary = ConversationSummary::new("short existing summary", 100, 4);
    summary.represented_source_tokens = 500_000;
    session.conversation_summary = Some(summary);

    let candidate = build_forced_compression_candidate_plan_with_fixed_tokens(
        &session,
        "test-model",
        Some(&budget()),
        0.20,
        CompressionTriggerType::Auto,
        0,
    )
    .expect("a cumulative source budget is capped before invoking the model");
    assert!(candidate.target_summary_tokens > 0);
    assert!(candidate.target_summary_tokens < 100_000);
    assert!(candidate.projected_usage_after_percent <= 40.0);
    let represented = candidate.represented_source_tokens;
    assert_eq!(represented, 500_000 + candidate.source_tokens);
    let plan =
        finalize_compression_candidate_plan(&session, candidate, "bounded summary".into()).unwrap();
    assert!(plan.summary_budget_clamped);
    apply_compression_plan(&mut session, plan);
    let summary = session.conversation_summary.as_ref().unwrap();
    assert_eq!(summary.represented_source_tokens, represented);
    assert!(summary.budget_clamped);
}

#[test]
fn dynamic_summary_modes_reject_required_content_that_exceeds_target() {
    let mut session = Session::new("dynamic-required-floor", "test-model");
    session.add_message(Message::system("system"));
    session.add_message(Message::user("past request"));
    session.add_message(Message::assistant("past detail", None));
    session.add_message(Message::user("current request"));
    let fixed_tokens = budget().compression_target_context_tokens();
    for build in [
        build_forced_compression_candidate_plan_with_fixed_tokens,
        build_message_summary_candidate_plan_with_fixed_tokens,
    ] {
        let error = build(
            &session,
            "test-model",
            Some(&budget()),
            0.20,
            CompressionTriggerType::Auto,
            fixed_tokens,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            CompressionPlanError::ProtectedContentExceedsTarget { .. }
        ));
    }
    assert!(session.messages.iter().all(|message| !message.compressed));
    assert!(session.compression_events.is_empty());
}

fn budget() -> TokenBudget {
    let mut budget = TokenBudget::for_model(16_000);
    budget.compression_target_percent = 40;
    budget.working_reserve_tokens = 0;
    budget
}

fn candidate(session: &Session) -> Result<CompressionCandidatePlan, CompressionPlanError> {
    build_message_summary_candidate_plan_with_fixed_tokens(
        session,
        "test-model",
        Some(&budget()),
        0.20,
        CompressionTriggerType::Manual,
        0,
    )
}

fn tool_call(id: &str, content: &str, name: &str) -> Message {
    Message::assistant(
        content,
        Some(vec![ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: r#"{"file_path":"/secret/tool-argument.rs"}"#.into(),
            },
        }]),
    )
}

fn event(kind: CompressionEventKind) -> CompressionEvent {
    let mut event = CompressionEvent::new(
        0,
        0,
        0.0,
        0.0,
        0,
        CompressionTriggerType::Manual,
        0.0,
        None,
        0,
    );
    event.kind = kind;
    event
}

#[test]
fn archives_all_eligible_history_including_recent_completed_skill_tools() {
    let mut session = Session::new("message-summary-all", "test-model");
    session.add_message(Message::system("system"));
    session.add_message(Message::user("old requirement"));
    session.add_message(Message::assistant("old answer", None));
    let mut anchor = Message::assistant("required child boundary", None);
    anchor.never_compress = true;
    let anchor_id = anchor.id.clone();
    session.add_message(anchor);
    let current = Message::user("current request");
    let current_id = current.id.clone();
    session.add_message(current);
    session.add_message(tool_call("skill", "loading guidance", "load_skill"));
    session.add_message(Message::tool_result("skill", "tool-only-result-sentinel"));
    session.add_message(Message::assistant("most recent prose", None));

    let plan = candidate(&session).unwrap();
    assert_eq!(plan.kind, CompressionEventKind::MessageSummary);
    assert_eq!(plan.compressed_message_ids.len(), 5);
    assert!(!plan.compressed_message_ids.contains(&anchor_id));
    assert!(!plan.compressed_message_ids.contains(&current_id));
    assert_eq!(
        plan.messages_to_summarize
            .iter()
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>(),
        [
            "old requirement",
            "old answer",
            "loading guidance",
            "most recent prose"
        ]
    );
    assert!(!plan.merge_existing_summary);
}

#[test]
fn source_contains_only_prose_and_budget_excludes_tool_payloads() {
    let mut session = Session::new("message-summary-fields", "test-model");
    let mut assistant = tool_call("call", "assistant prose", "Write");
    assistant.reasoning = Some("hidden-reasoning-sentinel".into());
    assistant.reasoning_signature = Some("signature-sentinel".into());
    assistant.content_parts = Some(vec![]);
    assistant.image_ocr = Some(vec![]);
    assistant.metadata = Some(serde_json::json!({"private": "metadata-sentinel"}));
    session.add_message(Message::user("past user prose"));
    session.add_message(assistant);
    session.add_message(Message::tool_result(
        "call",
        "tool-output-sentinel ".repeat(8_000),
    ));
    session.add_message(Message::user("current input"));

    let plan = candidate(&session).unwrap();
    let counter = TiktokenTokenCounter::default();
    assert_eq!(
        plan.source_tokens,
        counter.count_messages(&plan.messages_to_summarize)
    );
    assert_eq!(
        plan.target_summary_tokens,
        ((plan.source_tokens as f64) * 0.20).ceil() as u32
    );
    for source in &plan.messages_to_summarize {
        assert!(matches!(source.role, Role::User | Role::Assistant));
        assert!(source.reasoning.is_none());
        assert!(source.reasoning_signature.is_none());
        assert!(source.content_parts.is_none());
        assert!(source.image_ocr.is_none());
        assert!(source.metadata.is_none());
        assert!(source.phase.is_none());
        assert!(source.tool_calls.is_none());
        assert!(source.tool_call_id.is_none());
        assert!(source.tool_success.is_none());
    }
    let serialized = serde_json::to_string(&plan.messages_to_summarize).unwrap();
    assert!(!serialized.contains("sentinel"));
    assert!(!serialized.contains("/secret/tool-argument.rs"));
}

#[test]
fn internal_handoff_is_archived_without_summarizing_it_or_dropping_the_active_resume() {
    use bamboo_domain::session::history::{
        APPROVAL_HANDOFF_INSTRUCTION, APPROVAL_HANDOFF_SUBSYSTEM,
    };

    let mut session = Session::new("handoff", "test-model");
    // Older handoffs have the canonical Inbox marker but no hidden_from_ui flag.
    let mut handoff = Message::user("Approval handoff");
    handoff.metadata = Some(serde_json::json!({"session_message": {
        "id": handoff.id,
        "source":{"type":"runtime","subsystem":APPROVAL_HANDOFF_SUBSYSTEM},
        "kind":"runtime_instruction",
        "body":{"type":"runtime_instruction","instruction":APPROVAL_HANDOFF_INSTRUCTION}
    }}));
    session.add_message(handoff);
    let mut resume = Message::user("Continue this goal");
    resume.metadata =
        Some(serde_json::json!({"hidden_from_ui":true,"runtime_kind":"goal_continue"}));
    session.add_message(resume);
    let plan = candidate(&session).unwrap();
    assert_eq!(
        plan.compressed_message_ids,
        [session.messages[0].id.clone()]
    );
    assert!(plan.messages_to_summarize.is_empty());
    assert_eq!((plan.source_tokens, plan.target_summary_tokens), (0, 0));

    let mut waiting = session.clone();
    waiting.add_message(tool_call("pending", "", "Read"));
    assert!(matches!(
        candidate(&waiting),
        Err(CompressionPlanError::MessageSummaryPendingToolResults)
    ));

    // Older synthetic resume notices may carry only the runtime kind.
    for kind in ["retry_resume", "gold_goal_resume", "stop_hook_continuation"] {
        session.messages[0].metadata = Some(serde_json::json!({"runtime_kind":kind}));
        assert!(
            candidate(&session)
                .unwrap()
                .messages_to_summarize
                .is_empty(),
            "{kind}"
        );
    }

    // Content alone cannot identify internal messages.
    session.messages[0].metadata = None;
    let visible = candidate(&session).unwrap();
    assert_eq!(visible.messages_to_summarize.len(), 1);
    assert_eq!(visible.messages_to_summarize[0].content, "Approval handoff");
}

#[test]
fn tool_only_pass_archives_without_llm_summary_or_tool_derived_recovery() {
    let mut session = Session::new("message-summary-tool-only", "test-model");
    session.add_message(tool_call("call", "", "Write"));
    session.add_message(Message::tool_result("call", "tool-only payload"));
    session.add_message(Message::user("current request"));
    let original_messages = session.messages.clone();
    let candidate = candidate(&session).unwrap();
    assert!(candidate.messages_to_summarize.is_empty());
    assert_eq!(candidate.source_tokens, 0);
    assert_eq!(candidate.target_summary_tokens, 0);
    let plan = finalize_compression_candidate_plan(&session, candidate, String::new()).unwrap();
    assert_eq!(plan.summary_tokens, 0);
    assert_eq!(apply_compression_plan(&mut session, plan), 2);
    assert!(session.conversation_summary.is_none());
    assert_eq!(session.messages.len(), original_messages.len());
    assert!(session.messages[..2].iter().all(|m| m.compressed));
    assert!(!session.messages[2].compressed);
    assert_eq!(session.messages[0].content, original_messages[0].content);
    assert_eq!(
        serde_json::to_value(&session.messages[0].tool_calls).unwrap(),
        serde_json::to_value(&original_messages[0].tool_calls).unwrap()
    );
    assert_eq!(session.messages[1].content, "tool-only payload");
    assert_eq!(
        session.compression_events.last().unwrap().kind,
        CompressionEventKind::MessageSummary
    );
    assert!(session
        .messages
        .iter()
        .all(|m| !is_post_compaction_recovery(m)));
}

#[test]
fn completed_batches_can_reuse_a_tool_call_identifier() {
    let mut session = Session::new("message-summary-reused-tool-id", "test-model");
    session.add_message(Message::user("previous request"));
    for name in ["Read", "Grep"] {
        session.add_message(tool_call("reused", "checking", name));
        session.add_message(Message::tool_result("reused", "completed"));
    }
    session.add_message(Message::user("current request"));

    let plan = candidate(&session).expect("each assistant batch has its own matching result");
    assert_eq!(plan.compressed_message_ids.len(), 5);
    assert_eq!(plan.messages_to_summarize.len(), 3);
}

#[test]
fn unmatched_results_leave_the_active_view_with_raw_history_intact() {
    for messages in [
        vec![Message::tool_result("orphan", "orphan payload")],
        vec![
            tool_call("duplicate", "calling", "Read"),
            Message::tool_result("duplicate", "first result"),
            Message::tool_result("duplicate", "second result"),
        ],
        vec![
            tool_call("first", "calling", "Read"),
            tool_call("second", "calling", "Read"),
            Message::tool_result("first", "late result from the previous batch"),
            Message::tool_result("second", "current result"),
        ],
    ] {
        let mut session = Session::new("message-summary-incomplete", "test-model");
        session.add_message(Message::user("old prose"));
        for message in messages {
            session.add_message(message);
        }
        session.add_message(Message::user("current request"));
        let original = session.messages.clone();
        assert!(bamboo_domain::validate_message_summary_tool_protocol(&session).is_err());
        let candidate = candidate(&session).unwrap();
        assert!(candidate
            .messages_to_summarize
            .iter()
            .all(|m| m.role != Role::Tool));
        let plan = finalize_compression_candidate_plan(&session, candidate, "earlier work".into())
            .unwrap();
        assert_eq!(
            apply_compression_plan(&mut session, plan),
            original.len() - 1
        );
        bamboo_domain::validate_message_summary_tool_protocol(&session).unwrap();
        assert_eq!(session.messages.len(), original.len());
        let event = &session.compression_events[0];
        for (index, (saved, raw)) in session.messages.iter().zip(&original).enumerate() {
            let mut saved = saved.clone();
            if index + 1 < original.len() {
                assert!(saved.compressed);
                assert_eq!(
                    saved.compressed_by_event_id.take().as_ref(),
                    Some(&event.id)
                );
                saved.compressed = false;
            }
            assert_eq!(
                serde_json::to_value(saved).unwrap(),
                serde_json::to_value(raw).unwrap()
            );
        }
    }
}

#[test]
fn orphan_archival_respects_live_calls_pins_and_the_frozen_cut() {
    let mut session = Session::new("summary-orphan-boundary", "test-model");
    session.add_message(Message::user("current request"));
    let mut call = tool_call("pending", "checking", "Read");
    call.never_compress = true;
    session.add_message(call);
    let orphan = Message::tool_result("earlier", "unmatched result");
    session.add_message(orphan.clone());

    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryPendingToolResults)
    ));
    session.add_message(Message::tool_result("pending", "completed"));
    session.messages[2].never_compress = true;
    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryToolProtocol { .. })
    ));

    session.messages[2].never_compress = false;
    let plan = candidate(&session).unwrap();
    assert_eq!(plan.compressed_message_ids, [orphan.id]);
    assert!(plan.messages_to_summarize.is_empty());
    let plan = plan.at_message_summary_checkpoint(session.messages.len());
    session.add_message(Message::tool_result(
        "pending",
        "late duplicate in retained suffix",
    ));
    assert!(matches!(
        finalize_compression_candidate_plan(&session, plan, String::new()),
        Err(CompressionPlanError::CandidateSetChanged)
    ));
    assert!(session.messages.iter().all(|m| !m.compressed));
}

#[test]
fn unresolved_tools_wait_for_a_new_user_turn_and_no_live_wait() {
    let mut session = Session::new("message-summary-pending-tool", "test-model");
    session.add_message(Message::user("original request"));
    session.add_message(tool_call("pending", "checking", "write_stdin"));
    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryPendingToolResults)
    ));

    for kind in [
        "retry_resume",
        "stop_hook_continuation",
        "run_budget_summary",
        "max_rounds_summary",
        "counted_loop_iteration",
    ] {
        let mut synthetic = session.clone();
        let mut resume = Message::user("continue the current turn");
        resume.metadata = Some(serde_json::json!({"runtime_kind": kind}));
        synthetic.add_message(resume);
        assert!(
            matches!(
                candidate(&synthetic),
                Err(CompressionPlanError::MessageSummaryToolProtocol { .. })
            ),
            "{kind} is part of the original turn"
        );
    }

    let mut direction = Message::user("Continue");
    direction.metadata = Some(serde_json::json!({"runtime_kind": "no_progress_continue"}));
    session.add_message(direction);
    let plan = candidate(&session).expect("a later user request supersedes the unanswered call");
    session.pending_question = Some(bamboo_domain::PendingQuestion {
        tool_call_id: "pending".into(),
        tool_name: "write_stdin".into(),
        question: "May this command continue?".into(),
        options: vec![],
        allow_custom: true,
        source: bamboo_domain::PendingQuestionSource::default(),
    });
    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryPendingToolResults)
    ));
    assert!(matches!(
        finalize_compression_candidate_plan(&session, plan, "summary".into()),
        Err(CompressionPlanError::CandidateSetChanged)
    ));
}

#[test]
fn paired_tool_placeholder_waits_until_the_question_is_answered() {
    let mut session = Session::new("message-summary-tool-placeholder", "test-model");
    session.add_message(Message::user("current request"));
    session.add_message(tool_call("clarification", "asking", "clarify"));
    session.add_message(Message::tool_result("clarification", "waiting for input"));
    let plan = candidate(&session).expect("the tool rows are structurally paired");
    session.pending_question = Some(bamboo_domain::PendingQuestion {
        tool_call_id: "clarification".into(),
        tool_name: "clarify".into(),
        question: "What should I use?".into(),
        options: vec![],
        allow_custom: true,
        source: bamboo_domain::PendingQuestionSource::AgenticClarification,
    });

    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryPendingToolResults)
    ));
    assert!(matches!(
        finalize_compression_candidate_plan(&session, plan, "summary".into()),
        Err(CompressionPlanError::CandidateSetChanged)
    ));

    session.pending_question = None;
    session.messages.last_mut().unwrap().content = "user response".into();
    let plan = candidate(&session).expect("the replaced tool result can now be archived");
    assert_eq!(plan.compressed_message_ids.len(), 2);
}

#[test]
fn an_older_unanswered_call_cannot_be_archived_during_legacy_tool_work() {
    use bamboo_domain::{AgentRuntimeState, AgentStatusState};

    let mut session = Session::new("message-summary-legacy-tool-work", "test-model");
    session.add_message(Message::user("earlier request"));
    session.add_message(tool_call("pending", "polling", "write_stdin"));
    session.add_message(Message::user("new request"));

    let mut legacy = AgentRuntimeState::new("legacy");
    legacy.status = AgentStatusState::Running;
    legacy.tools.active_tool_calls = 1;
    session.metadata.insert(
        "agent.runtime.state".into(),
        serde_json::to_string(&legacy).unwrap(),
    );
    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryPendingToolResults)
    ));

    legacy.status = AgentStatusState::Suspended;
    legacy.tools.active_tool_calls = 0;
    session.metadata.insert(
        "agent.runtime.state".into(),
        serde_json::to_string(&legacy).unwrap(),
    );
    let mut running = AgentRuntimeState::new("current");
    running.status = AgentStatusState::Running;
    session.agent_runtime_state = Some(running);
    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryPendingToolResults)
    ));

    legacy.status = AgentStatusState::Running;
    legacy.version += 1;
    for unknown in [
        "not valid json".into(),
        serde_json::to_string(&legacy).unwrap(),
    ] {
        session
            .metadata
            .insert("agent.runtime.state".into(), unknown);
        assert!(matches!(
            candidate(&session),
            Err(CompressionPlanError::MessageSummaryPendingToolResults)
        ));
    }

    legacy.version = bamboo_domain::AGENT_RUNTIME_STATE_VERSION;
    session.metadata.insert(
        "agent.runtime.state".into(),
        serde_json::to_string(&legacy).unwrap(),
    );
    assert!(candidate(&session).is_ok());
}

#[test]
fn protected_tool_batch_does_not_block_message_summary() {
    for protect_call in [true, false] {
        let mut session = Session::new("message-summary-protected-tool", "test-model");
        session.add_message(Message::user("old request"));
        // An earlier batch can reuse the provider's call ID without inheriting
        // the later batch's pin.
        session.add_message(tool_call("reused", "old assistant prose", "Read"));
        session.add_message(Message::tool_result("reused", "old unpinned result"));
        let mut call = tool_call(
            "reused",
            "protected assistant prose",
            "discover_capabilities",
        );
        call.tool_calls
            .as_mut()
            .unwrap()
            .extend(tool_call("sibling", "", "Read").tool_calls.unwrap());
        let mut result = Message::tool_result("reused", "protected discovery result");
        call.never_compress = protect_call;
        result.never_compress = !protect_call;
        let sibling = Message::tool_result("sibling", "unmarked sibling result");
        let retained_ids = [call.id.clone(), sibling.id.clone(), result.id.clone()];
        session.add_message(call);
        session.add_message(sibling);
        session.add_message(result);
        session.add_message(Message::assistant("later prose", None));
        session.add_message(Message::user("current request"));

        let candidate = candidate(&session).expect("eligible history can be compacted");
        assert_eq!(candidate.compressed_message_ids.len(), 4);
        assert_eq!(
            candidate
                .messages_to_summarize
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            ["old request", "old assistant prose", "later prose"]
        );
        let plan =
            finalize_compression_candidate_plan(&session, candidate, "summary".into()).unwrap();
        assert_eq!(apply_compression_plan(&mut session, plan), 4);
        let active_tool_ids = session
            .messages
            .iter()
            .filter(|message| !message.compressed)
            .filter(|message| message.role == Role::Tool || message.tool_calls.is_some())
            .map(|message| message.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(active_tool_ids, retained_ids.each_ref().map(String::as_str));
        bamboo_domain::validate_message_summary_tool_protocol(&session).unwrap();
    }
}

#[test]
fn incomplete_pinned_tool_batch_remains_a_blocker_after_a_new_user_turn() {
    let mut session = Session::new("message-summary-pinned-incomplete", "test-model");
    session.add_message(Message::user("older request"));
    let mut call = tool_call("pending", "", "discover_capabilities");
    call.never_compress = true;
    session.add_message(call);
    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryPendingToolResults)
    ));

    session.add_message(Message::user("new request"));
    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryToolProtocol { .. })
    ));
}

#[test]
fn message_summary_rejects_a_message_identifier_shared_across_retention() {
    let mut session = Session::new("message-summary-shared-message-id", "test-model");
    let retained = Message::user("current request");
    let mut archived = Message::user("older request");
    archived.id.clone_from(&retained.id);
    session.add_message(archived);
    session.add_message(retained);
    assert!(matches!(
        candidate(&session),
        Err(CompressionPlanError::MessageSummaryToolProtocol { .. })
    ));
}

#[test]
fn first_switch_rebuilds_legacy_summary_from_durable_prose_and_retires_recovery() {
    let mut session = Session::new("message-summary-migration", "test-model");
    let mut historical = Message::assistant("durable original prose", None);
    historical.compressed = true;
    session.add_message(historical);
    let mut old_tool = Message::tool_result("historic", "historical tool-output sentinel");
    old_tool.compressed = true;
    session.add_message(old_tool);
    let mut recovery =
        Message::assistant("[post-compaction-recovery]\n/secret/tool-argument.rs", None);
    recovery.never_compress = true;
    let recovery_id = recovery.id.clone();
    session.add_message(recovery);
    session.add_message(Message::assistant("new prose", None));
    session.add_message(Message::user("current request"));
    session.conversation_summary = Some(ConversationSummary::new(
        "legacy tool-derived sentinel",
        2,
        20,
    ));
    session
        .compression_events
        .push(event(CompressionEventKind::Summary));

    let candidate = candidate(&session).unwrap();
    assert!(!candidate.merge_existing_summary);
    assert_eq!(candidate.previous_represented_source_tokens, 0);
    assert!(candidate.compressed_message_ids.contains(&recovery_id));
    assert_eq!(
        candidate
            .messages_to_summarize
            .iter()
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>(),
        ["durable original prose", "new prose"]
    );
    let plan =
        finalize_compression_candidate_plan(&session, candidate, "prose summary".into()).unwrap();
    apply_compression_plan(&mut session, plan);
    assert!(session
        .messages
        .iter()
        .filter(|m| !m.compressed)
        .all(|m| !is_post_compaction_recovery(m)));
}

#[test]
fn later_pass_reuses_only_a_message_summary_and_counts_new_prose_once() {
    let mut session = Session::new("message-summary-reuse", "test-model");
    let mut historical = Message::assistant("already summarized prose", None);
    historical.compressed = true;
    session.add_message(historical);
    session.add_message(Message::assistant("new prose", None));
    session.add_message(Message::user("current request"));
    session.conversation_summary = Some(
        ConversationSummary::new("safe existing prose summary", 1, 20)
            .with_compression_metrics(100, 20, 0.20, false, None),
    );
    session
        .compression_events
        .push(event(CompressionEventKind::MessageSummary));
    session
        .compression_events
        .push(event(CompressionEventKind::RetrievalWindow));

    let plan = candidate(&session).unwrap();
    assert!(plan.merge_existing_summary);
    assert_eq!(plan.messages_to_summarize.len(), 1);
    assert_eq!(plan.messages_to_summarize[0].content, "new prose");
    assert_eq!(plan.previous_represented_source_tokens, 100);
    assert_eq!(plan.represented_source_tokens, 100 + plan.source_tokens);
    assert_eq!(
        plan.target_summary_tokens,
        ((plan.represented_source_tokens as f64) * 0.20).ceil() as u32
    );
}

#[test]
fn content_changed_after_selection_cannot_commit_a_stale_summary() {
    let mut session = Session::new("message-summary-stale", "test-model");
    session.add_message(Message::assistant("original prose", None));
    session.add_message(Message::user("current request"));
    let candidate = candidate(&session).unwrap();
    session.messages[0].content = "changed prose".into();
    assert!(matches!(
        finalize_compression_candidate_plan(&session, candidate, "original summary".into()),
        Err(CompressionPlanError::CandidateSetChanged)
    ));
    assert!(session.messages.iter().all(|m| !m.compressed));
}

#[test]
fn prose_archived_by_retrieval_after_the_last_message_summary_is_incorporated_once() {
    let mut session = Session::new("message-summary-after-retrieval", "test-model");
    let prior_summary_event = event(CompressionEventKind::MessageSummary);
    let retrieval_event = event(CompressionEventKind::RetrievalWindow);
    let mut represented = Message::assistant("already represented prose", None);
    represented.compressed = true;
    represented.compressed_by_event_id = Some(prior_summary_event.id.clone());
    session.add_message(represented);
    let mut hidden = Message::assistant("retrieval-archived prose", None);
    hidden.compressed = true;
    hidden.compressed_by_event_id = Some(retrieval_event.id.clone());
    session.add_message(hidden);
    session.add_message(Message::assistant("new prose", None));
    session.add_message(Message::user("current request"));
    session.conversation_summary = Some(ConversationSummary::new("safe prior summary", 1, 20));
    session
        .compression_events
        .extend([prior_summary_event, retrieval_event]);

    let plan = candidate(&session).unwrap();
    assert!(plan.merge_existing_summary);
    assert_eq!(
        plan.messages_to_summarize
            .iter()
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>(),
        ["retrieval-archived prose", "new prose"]
    );
    assert_eq!(plan.compressed_message_ids.len(), 1);
}

#[test]
fn adoption_without_previous_summary_recovers_archived_prose() {
    let mut session = Session::new("message-summary-no-prior-summary", "test-model");
    let mut hidden = Message::user("previously archived user requirement");
    hidden.compressed = true;
    session.add_message(hidden);
    session.add_message(Message::assistant("new prose", None));
    session.add_message(Message::user("current request"));
    session
        .compression_events
        .push(event(CompressionEventKind::RetrievalWindow));

    let plan = candidate(&session).unwrap();
    assert!(!plan.merge_existing_summary);
    assert_eq!(
        plan.messages_to_summarize
            .iter()
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>(),
        ["previously archived user requirement", "new prose"]
    );
}

#[test]
fn empty_summary_cannot_silently_discard_represented_prose() {
    let mut session = Session::new("message-summary-empty-output", "test-model");
    session.add_message(Message::assistant("important prose", None));
    session.add_message(Message::user("current request"));
    let candidate = candidate(&session).unwrap();
    assert!(matches!(
        finalize_compression_candidate_plan(&session, candidate, String::new()),
        Err(CompressionPlanError::EmptyMessageSummary)
    ));
    assert!(session.messages.iter().all(|m| !m.compressed));
}

#[test]
fn tool_only_pass_omits_a_private_legacy_summary_without_replaying_its_archive() {
    let mut session = Session::new("private-carry", "test-model");
    let mut prior = event(CompressionEventKind::MessageSummary);
    prior.messages_compressed = 2;
    let mut notice = Message::user("private control");
    notice.metadata = Some(serde_json::json!({"runtime_kind":"retry_resume"}));
    for mut row in [
        notice,
        Message::assistant("old public prose".repeat(500), None),
    ] {
        row.compressed = true;
        row.compressed_by_event_id = Some(prior.id.clone());
        session.add_message(row);
    }
    session.compression_events.push(prior);
    session.conversation_summary = Some(ConversationSummary::new("legacy paraphrase", 2, 8));
    session.add_message(tool_call("read", "", "Read"));
    session.add_message(Message::tool_result("read", "tool-only payload"));
    session.add_message(Message::user("current request"));
    let selection = candidate(&session).unwrap();
    assert!(!selection.merge_existing_summary);
    assert_eq!(selection.previous_represented_source_tokens, 0);
    assert!(selection.messages_to_summarize.is_empty());
    let plan = finalize_compression_candidate_plan(&session, selection, String::new()).unwrap();
    assert_eq!(apply_compression_plan(&mut session, plan), 2);
    assert!(session.conversation_summary.is_none());
    assert_eq!(
        session
            .reopened_compaction_history()
            .unwrap()
            .messages
            .len(),
        5
    );
    session.add_message(Message::assistant("new public prose", None));
    let next = candidate(&session).unwrap();
    assert_eq!(next.messages_to_summarize.len(), 1);
    assert_eq!(next.messages_to_summarize[0].content, "new public prose");
}

#[test]
fn private_rows_archived_after_the_summary_do_not_invalidate_it() {
    let mut session = Session::new("private-later", "test-model");
    let prior = event(CompressionEventKind::MessageSummary);
    let retrieval = event(CompressionEventKind::RetrievalWindow);
    let mut draft = Message::assistant("private later draft", None);
    draft.metadata = Some(serde_json::json!({"hidden_from_ui":true}));
    draft.compressed = true;
    draft.compressed_by_event_id = Some(retrieval.id.clone());
    session.add_message(draft);
    session.compression_events.extend([prior, retrieval]);
    session.conversation_summary = Some(ConversationSummary::new("prior clean prose", 1, 4));
    session.add_message(Message::assistant("new public prose", None));
    session.add_message(Message::user("current request"));
    let selection = candidate(&session).unwrap();
    assert!(selection.merge_existing_summary);
    assert_eq!(selection.messages_to_summarize.len(), 1);
    assert_eq!(
        selection.messages_to_summarize[0].content,
        "new public prose"
    );
    let plan =
        finalize_compression_candidate_plan(&session, selection, "filtered prose".into()).unwrap();
    apply_compression_plan(&mut session, plan);
    assert_eq!(
        session.summary_for_prompt().unwrap().content,
        "filtered prose"
    );
    // Restoring another body must not borrow the new writer's provenance.
    session.conversation_summary.as_mut().unwrap().content = "old draft paraphrase".into();
    assert!(session.summary_for_prompt().is_none());
}

#[test]
fn tool_only_archive_keeps_the_existing_summary_version() {
    use bamboo_domain::{SummaryOrigin, SummaryVersion};
    for origin in [
        Some(SummaryOrigin::Edited),
        Some(SummaryOrigin::Generated),
        Some(SummaryOrigin::Exact),
        None,
    ] {
        let mut session = Session::new("carry-forward", "test-model");
        let mut summary = ConversationSummary::new("prior prose", 2, 3);
        summary.represented_source_tokens = 200;
        summary.version_info = origin.map(|origin| SummaryVersion {
            number: 7,
            origin,
            restored_from: None,
        });
        let before = serde_json::to_value(&summary.version_info).unwrap();
        session.conversation_summary = Some(summary);
        session
            .compression_events
            .push(event(CompressionEventKind::MessageSummary));
        session.add_message(tool_call("exchange", "", "Read"));
        session.add_message(Message::tool_result("exchange", "tool result".repeat(256)));
        session.add_message(Message::user("current request"));
        let candidate = candidate(&session).unwrap();
        assert!(candidate.merge_existing_summary && candidate.messages_to_summarize.is_empty());
        let plan =
            finalize_compression_candidate_plan(&session, candidate, "prior prose".into()).unwrap();
        assert_eq!(apply_compression_plan(&mut session, plan), 2);
        let after = session.conversation_summary.as_ref().unwrap();
        assert_eq!(serde_json::to_value(&after.version_info).unwrap(), before);
        assert!(session
            .compression_events
            .last()
            .unwrap()
            .model_used
            .is_none());
    }
}
