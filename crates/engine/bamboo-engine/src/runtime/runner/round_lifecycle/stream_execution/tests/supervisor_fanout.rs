//! Fixed-workload offline benchmark. Real final-message UUIDs vary slightly
//! in token length. Compare medians across five runs of each test binary.
//! No plugin host, model, or user home is involved.
use super::*;
use bamboo_domain::{
    ManagedRootHandoffFormat, ObserverSupervisedRootInput, ObserverSupervisedRootOutcome,
    RootFinalMessageReference, SessionAuthorityIdentity, SessionMessageBody, SessionMessageContent,
    SessionMessageEnvelope, SessionMessageId, SessionMessageKind, SessionMessageSource,
    SessionRuntimeInstruction, SupervisedRootOutcomeResult, SupervisorCurrentUserTarget,
    DEFAULT_SUPERVISOR_SESSION_ID,
};
use bamboo_orchestration::managed_session::{project_handoff_notice, DISPATCH_CONFIRMATION};
use serde_json::json;
use uuid::Uuid;

fn parent() -> Session {
    let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "test-model");
    session.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: Uuid::from_u128(1),
    };
    let mut question =
        Message::user("并行核对各模块的兼容性，保留原始证据，完成后汇总，未经我确认不要合并。");
    question.id = "goal-regression".into();
    session.add_message(question);
    session
}

// One independent Session, a successful subscribed create receipt, and
// the exact Worker-authored summary format used by the native Host.
fn dispatch(s: &mut Session, number: u64) -> SessionMessageEnvelope {
    let id = format!("worker-{number:04}");
    let mut worker = Session::new(&id, "test-model");
    worker.created_at = "2026-01-01T00:00:00Z".parse().unwrap();
    let operation = Uuid::from_u128(1000 + number as u128);
    let input = ObserverSupervisedRootInput {
        receipt_id: SessionMessageId::stable("first", &json!(id)),
        operation_id: SessionMessageId::parse(operation.to_string()).unwrap(),
        generation: 1,
    };
    let title = format!("兼容性检查 {number:04}");
    let instruction = format!("核对模块 {number:04} 的输入格式与向后兼容性。给出文件位置、测试结果和未覆盖场景，仅检查当前模块。");
    let call = format!("call-{number}");
    s.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: call.clone(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "session_control".into(),
                arguments: json!({"action":"create","request":{
                    "operation_id":operation,"expected_state_revision":1,"title":title,
                    "message":instruction,"notify_on_material_event":true
                }})
                .to_string(),
            },
        }]),
    ));
    s.add_message(Message::tool_result(
        call,
        json!({
            "action":"create", "operation_id":operation, "target_session_id":id, "project_id":null,
            "created_durable":true, "linked":null, "state_revision":1, "link_revision":null,
            "management_link_changed":false, "admitted":true, "receipt_id":input.receipt_id,
            "generation":1, "activation":"activation_reserved", "replayed":false,
            "code":"admitted","notify_on_material_event":true, "note":DISPATCH_CONFIRMATION,
            "current_user_target": SupervisorCurrentUserTarget::capture(&worker).unwrap()
        })
        .to_string(),
    ));
    worker.add_message(Message::user(instruction));
    let result = Message::assistant(format!(
        "<!-- bamboo-handoff:v1 -->\n- **Task** {title}\n- **Conclusion** 模块 {number:04} 的历史输入仍可读取，新增字段通过兼容性测试。\n- **Evidence** `src/m{number}.rs:42`, `tests/m{number}.rs:17`\n- **Risk** 仅在本地验证，尚未运行跨平台集成测试。\n<!-- /bamboo-handoff:v1 -->\nFull evidence {number}"
    ), None);
    let reference = RootFinalMessageReference::capture(&result).unwrap();
    worker.add_message(result);
    let outcome = ObserverSupervisedRootOutcome {
        target_session_id: id.clone(),
        target_created_at: worker.created_at,
        run_id: format!("run-{number}"),
        sequence: 1,
        status: SupervisedRootOutcomeResult::Completed,
        inputs: vec![input.clone()],
    };
    let summary = project_handoff_notice(
        &outcome,
        Some(&reference),
        Some(&worker.messages.last().unwrap().content),
        ManagedRootHandoffFormat::WorkerSummary,
    );
    assert!(summary.contains(&title));
    SessionMessageEnvelope {
        id: SessionMessageId::stable("outcome", &json!(number)),
        source: SessionMessageSource::Runtime {
            subsystem: "supervised_root_outcome".into(),
        },
        target_session_id: s.id.clone(),
        kind: SessionMessageKind::RuntimeInstruction,
        body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
            instruction: "supervised_root_outcome_v1".into(),
            content: Some(SessionMessageContent::text(summary)),
            data: Some(
                json!({"target_session_id":id, "target_created_at":worker.created_at,
                "status":"completed","sequence":1,"run_id":outcome.run_id,"inputs":[input]}),
            ),
            provider_message: None,
        }),
        created_at: worker.created_at,
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: Some(input.operation_id.to_string()),
    }
}

fn admit(s: &mut Session, pending: Vec<SessionMessageEnvelope>) -> Vec<Message> {
    pending
        .into_iter()
        .enumerate()
        .map(|(i, env)| {
            let m = env.to_provider_message().unwrap();
            assert!(s.session_inbox_admission_mut().record(env.id, 1 + i as u64));
            s.add_message(m.clone());
            m
        })
        .collect()
}

async fn measure(source: &Session) -> u32 {
    let mut session = source.clone();
    let config = test_config(crate::runtime::context::DEFAULT_BASE_PROMPT);
    let prepared = browser_history_prepared(&session);
    let tools = [
        provider_visible_schema(
            "session_control",
            "Manage authorized Sessions",
            json!({"type":"object"}),
        ),
        provider_visible_schema(
            "session_history",
            "Read the exact Worker",
            json!({"type":"object"}),
        ),
        provider_visible_schema(
            "session_history_current",
            "Read original rows",
            json!({"type":"object","properties":{"action":{"enum":["read_slice","search_current","read_current","read_around"]}}}),
        ),
        provider_visible_schema(
            "work_project_manager",
            "Manage project work",
            json!({"type":"object"}),
        ),
    ];
    let llm = mock_llm(vec![LLMChunk::Token("fixture".to_owned()), LLMChunk::Done]);
    let provider: Arc<dyn LLMProvider> = llm.clone();
    let (events, _rx) = mpsc::channel(64);
    let projected = RequestProjection::new(&config, "test-model", &tools, &provider)
        .measure(&session, &prepared, None)
        .await
        .unwrap();
    execute_llm_stream(
        &mut session,
        &config,
        &provider,
        &prepared,
        &tools,
        &LlmStreamFrame {
            event_tx: &events,
            cancel_token: &CancellationToken::new(),
            session_id: DEFAULT_SUPERVISOR_SESSION_ID,
            model: "test-model",
            provider_name: Some("openai"),
            provider_type: Some("openai"),
            reasoning_effort: None,
            output_limit_recovery: None,
            budget: &TokenBudget::new(400_000, 128, Default::default()),
            observation_progress_hint: None,
            prompt_memory_exposure: None,
        },
    )
    .await
    .unwrap();
    let body = llm
        .requested_responses_body
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    assert!(body.to_string().contains("未经我确认不要合并"));
    assert_eq!(
        llm.ir_call_count.load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    let meta: serde_json::Value =
        serde_json::from_str(&session.metadata["llm_request_render"]).unwrap();
    assert_eq!(meta["total_input_tokens"], projected.input_tokens);
    projected.input_tokens
}

#[tokio::test]
#[ignore = "BAMBOO_PLUGIN_OFFLINE=1 cargo test -p bamboo-engine --lib supervisor_context_benchmark -- --ignored --nocapture"]
async fn supervisor_context_benchmark() {
    assert_eq!(std::env::var("BAMBOO_PLUGIN_OFFLINE").as_deref(), Ok("1"));
    let _env = isolate_prompt_safe_env_cache().await;
    for n in [0, 10, 50, 100] {
        let mut s = parent();
        let pending = (1..=n).map(|i| dispatch(&mut s, i)).collect();
        let dispatched = measure(&s).await;
        s.add_message(Message::assistant("已安排兼容性检查。", None));
        let batch = admit(&mut s, pending);
        let burst = measure(&s).await;
        if n > 0 {
            let report = crate::runtime::runner::loop_execution::delivery_for_replay(&s, &batch);
            assert_eq!(report.content.matches("兼容性检查").count(), n as usize);
            s.add_message(report);
        }
        s.add_message(Message::user("汇总进度和需要我决定的事。"));
        let next = measure(&s).await;
        println!(
            "supervisor_context {}",
            json!({"workers":n,"dispatched":dispatched,"burst":burst,"next":next,"source_rows":s.messages.len()})
        );
    }
}

use bamboo_orchestration::managed_session::board::WorkerBoard;

#[test]
fn board_is_request_only_and_keeps_human_quotes_and_original_evidence() {
    let mut s = parent();
    let pending = (1..=10).map(|n| dispatch(&mut s, n)).collect();
    let notices = admit(&mut s, pending);
    let delivery = crate::runtime::runner::loop_execution::delivery_for_replay(&s, &notices);
    let human = Message::user(&notices[0].content);
    let quote = Message::assistant(&delivery.content, None);
    s.add_message(delivery.clone());
    s.add_message(human.clone());
    s.add_message(quote.clone());
    let board = WorkerBoard::read(&s, s.messages.len());
    let page = board.page(Some("goal-regression"), 2, 3);
    assert_eq!(page["total"], 10);
    assert_eq!(page["next_offset"], 5);
    assert_eq!(page["entries"][0]["state"], "reported");
    assert_eq!(page["entries"][0]["session_id"], "worker-0003");
    assert!(page["entries"][0]["report"]
        .as_str()
        .unwrap()
        .contains("src/m3.rs"));
    let projection = board.projection(&s, &s.messages, true).unwrap();
    let mut wire = s.messages.clone();
    projection.apply(&mut wire);
    assert!(wire.contains(&human) && wire.contains(&quote));
    assert!(!wire.contains(&delivery) && s.messages.contains(&delivery));
    assert_eq!(
        wire.iter()
            .filter(|m| m.content.starts_with("Worker board"))
            .count(),
        1
    );
    assert!(wire.contains(&notices[9]) && !wire.contains(&notices[0]));
    assert_eq!(s.messages.len(), 34);
    s.authority_identity = SessionAuthorityIdentity::Ordinary;
    assert_eq!(
        WorkerBoard::read(&s, s.messages.len()).page(None, 0, 10)["total"],
        0
    );
}

#[test]
fn board_retains_incomplete_batches_stale_lifetimes_failures_and_protected_rows() {
    let mut s = parent();
    let mut pending: Vec<_> = (1..=12).map(|n| dispatch(&mut s, n)).collect();
    for (i, field, value) in [
        (0, "target_created_at", json!("2025-01-01T00:00:00Z")),
        (1, "status", json!("failed")),
        (2, "status", json!("cancelled")),
        (3, "status", json!("suspended")),
    ] {
        let SessionMessageBody::RuntimeInstruction(body) = &mut pending[i].body else {
            unreachable!()
        };
        body.data.as_mut().unwrap()[field] = value;
    }
    let notices = admit(&mut s, pending);
    s.messages[9].never_compress = true;
    s.messages[12].tool_success = Some(false);
    let board = WorkerBoard::read(&s, s.messages.len());
    let page = board.page(None, 0, 20);
    assert_eq!(page["total"], 11);
    for (i, state) in ["admitted", "failed", "cancelled", "needs_input"]
        .iter()
        .enumerate()
    {
        assert_eq!(page["entries"][i]["state"], *state);
    }
    let mut prepared = s.messages.clone();
    prepared.remove(14);
    prepared[16].content.push_str(" edited");
    let projection = board.projection(&s, &prepared, true).unwrap();
    for row in [
        &s.messages[10],
        &s.messages[11],
        &s.messages[13],
        &s.messages[18],
        &notices[0],
        &notices[1],
        &notices[2],
        &notices[3],
    ] {
        assert!(!projection.omit.contains(&row.id));
    }
}

#[test]
fn board_groups_goals_independently_of_project_count_and_paginates() {
    for project in [None, Some("only-project")] {
        let mut s = parent();
        for i in 1..=25 {
            if i == 6 {
                s.add_message(Message::user("Another independent goal"));
            }
            dispatch(&mut s, i);
            if let Some(id) = project {
                let index = s.messages.len() - 1;
                let call = &mut s.messages[index - 1].tool_calls.as_mut().unwrap()[0];
                let mut args: serde_json::Value =
                    serde_json::from_str(&call.function.arguments).unwrap();
                args["request"]["project_id"] = json!(id);
                args["request"]["workspace_path"] = json!("/verified");
                call.function.arguments = args.to_string();
                let mut receipt: serde_json::Value =
                    serde_json::from_str(&s.messages[index].content).unwrap();
                receipt["project_id"] = json!(id);
                receipt["current_user_target"]["project_id"] = json!(id);
                s.messages[index].content = receipt.to_string();
            }
        }
        let board = WorkerBoard::read(&s, s.messages.len());
        assert_eq!(board.page(Some("goal-regression"), 0, 20)["total"], 5);
        assert_eq!(board.page(None, 0, 100)["next_offset"], 20);
        assert_eq!(
            board.page(None, 20, 20)["entries"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
        assert_eq!(
            board.page(None, 0, 1)["entries"][0]["project_id"],
            json!(project)
        );
        assert_eq!(WorkerBoard::read(&s, 11).page(None, 0, 10)["total"], 5);
    }
}

#[tokio::test]
async fn hundred_reports_fit_a_bounded_supervisor_request() {
    let _env = isolate_prompt_safe_env_cache().await;
    let mut s = parent();
    let empty = measure(&s).await;
    let pending = (1..=100).map(|n| dispatch(&mut s, n)).collect();
    let notices = admit(&mut s, pending);
    let report = crate::runtime::runner::loop_execution::delivery_for_replay(&s, &notices);
    s.add_message(report);
    s.add_message(Message::user("汇总进度和需要我决定的事。"));
    let total = measure(&s).await;
    assert!(total < empty + 10_000, "{total} vs {empty}");
}

#[test]
fn following_up_a_manager_keeps_its_original_goal_and_session() {
    let mut s = parent();
    dispatch(&mut s, 1);
    let call = &mut s.messages[1].tool_calls.as_mut().unwrap()[0];
    let mut args: serde_json::Value = serde_json::from_str(&call.function.arguments).unwrap();
    args["goal"] = json!({"scope":"standalone"});
    call.function.arguments = args.to_string();
    let receipt: serde_json::Value = serde_json::from_str(&s.messages[2].content).unwrap();
    let followup = Uuid::from_u128(123_456);
    s.add_message(Message::user(
        "Please also check compatibility with older readers",
    ));
    s.add_message(Message::assistant(
        "",
        Some(vec![ToolCall{
        id:"followup".into(),tool_type:"function".into(),
        function:FunctionCall{name:"session_control".into(),arguments:json!({
            "action":"followup","target_session_id":"worker-0001",
            "target_ref":receipt["current_user_target"],"operation_id":followup,
            "message":"Check the same input with the older reader","notify_on_material_event":true
        }).to_string()}
    }]),
    ));
    s.add_message(Message::tool_result("followup",json!({
        "action":"followup","target_session_id":"worker-0001","operation_id":followup,
        "receipt_id":"second-input","generation":1,"admitted":true,"activation":"active_notified",
        "notify_on_material_event":true
    }).to_string()));
    let page =
        WorkerBoard::read(&s, s.messages.len()).page(receipt["operation_id"].as_str(), 0, 10);
    assert_eq!(page["total"], 2);
    assert_eq!(page["entries"][1]["manager"], true);
    assert_eq!(page["entries"][1]["session_id"], "worker-0001");
    assert_eq!(page["entries"][1]["operation_id"], json!(followup));
}

#[test]
fn manager_board_tracks_an_approval_across_runs_only_for_the_original_receipt() {
    let mut session = parent();
    let mut finished = dispatch(&mut session, 1);
    let event = |seq: u64, status: &str, generation: u64| {
        let mut message = finished.clone();
        message.id = SessionMessageId::stable("observed", &json!([seq, status, generation]));
        let SessionMessageBody::RuntimeInstruction(body) = &mut message.body else {
            unreachable!()
        };
        let data = body.data.as_mut().unwrap();
        data["sequence"] = json!(seq);
        data["run_id"] = json!(format!("different-{seq}"));
        data["status"] = json!(status);
        data["inputs"][0]["generation"] = json!(generation);
        message
    };
    admit(
        &mut session,
        vec![
            event(2, "suspended", 1),
            event(1, "failed", 1),
            event(3, "failed", 2),
        ],
    );
    let page =
        |session: &Session| WorkerBoard::read(session, session.messages.len()).page(None, 0, 1);
    assert_eq!(page(&session)["entries"][0]["state"], "needs_input");
    let SessionMessageBody::RuntimeInstruction(body) = &mut finished.body else {
        unreachable!()
    };
    body.data.as_mut().unwrap()["sequence"] = json!(3);
    admit(&mut session, vec![finished]);
    assert_eq!(page(&session)["entries"][0]["state"], "reported");
    assert_eq!(page(&session)["entries"][0]["run_id"], "run-1");
}

#[test]
fn goal_receipt_is_acknowledged_only_by_the_durable_visible_copy() {
    let mut s = parent();
    let event = dispatch(&mut s, 1);
    let call = &mut s.messages[1].tool_calls.as_mut().unwrap()[0];
    let mut args: serde_json::Value = serde_json::from_str(&call.function.arguments).unwrap();
    args["goal"] = json!({"scope":"standalone"});
    call.function.arguments = args.to_string();
    let notices = admit(&mut s, vec![event]);
    let board = |session: &Session| WorkerBoard::read(session, session.messages.len());
    let display = crate::runtime::runner::loop_execution::delivery_for_replay(&s, &notices);
    s.add_message(Message::assistant(&display.content, None));
    assert_eq!(board(&s).pending_goal_reports(&s).len(), 1);
    let mut wrong = display.clone();
    wrong.id = "changed".into();
    wrong.content.push_str(" stale");
    s.add_message(wrong);
    assert_eq!(board(&s).pending_goal_reports(&s).len(), 1);
    use bamboo_orchestration::managed_session::board::{DELIVERY_CHECKS, PATHS_MISSING};
    let mut checked = s.clone();
    let mut annotated = display.clone();
    annotated.metadata.as_mut().unwrap()[DELIVERY_CHECKS] = json!([PATHS_MISSING]);
    checked.add_message(annotated);
    assert_eq!(board(&checked).pending_goal_reports(&checked).len(), 1);
    checked
        .messages
        .last_mut()
        .unwrap()
        .content
        .push_str(&format!("\n\n{PATHS_MISSING}"));
    assert!(board(&checked).pending_goal_reports(&checked).is_empty());
    s.add_message(display.clone());
    let saved = serde_json::to_vec(&s.messages).unwrap();
    s.messages = serde_json::from_slice(&saved).unwrap();
    assert!(board(&s).pending_goal_reports(&s).is_empty());
    assert_eq!(
        board(&s).page(None, 0, 1)["entries"][0]["delivery_ack"],
        display.id
    );
}

#[test]
fn mixed_visible_delivery_survives_restart_without_resending_the_goal() {
    let mut s = parent();
    let manager = dispatch(&mut s, 1);
    let call = &mut s.messages[1].tool_calls.as_mut().unwrap()[0];
    let mut args: serde_json::Value = serde_json::from_str(&call.function.arguments).unwrap();
    args["goal"] = json!({"scope":"standalone"});
    call.function.arguments = args.to_string();
    // The other receipt is valid but its dispatch is outside retained history.
    let ordinary = dispatch(&mut parent(), 2);
    // Keep enough live assignments to exercise actual context folding.
    let _ = dispatch(&mut s, 3);
    let _ = dispatch(&mut s, 4);
    let notices = admit(&mut s, vec![manager, ordinary]);
    let display = crate::runtime::runner::loop_execution::delivery_for_replay(&s, &notices);
    assert_eq!(display.content.matches("兼容性检查").count(), 2);
    s.add_message(display.clone());
    let mut restarted: Session = serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap();
    let read = |s: &Session| WorkerBoard::read(s, s.messages.len());
    assert_eq!(read(&restarted).page(None, 0, 5)["total"], 3);
    assert!(read(&restarted).pending_goal_reports(&restarted).is_empty());
    let mut wire = restarted.messages.clone();
    read(&restarted)
        .projection(&restarted, &wire, true)
        .unwrap()
        .apply(&mut wire);
    assert!(wire.contains(&display));
    restarted
        .messages
        .last_mut()
        .unwrap()
        .content
        .push_str(" changed");
    assert_eq!(read(&restarted).pending_goal_reports(&restarted).len(), 1);
}

#[test]
fn only_fresh_admitted_verified_goals_can_skip_supervisor_inference() {
    use crate::runtime::runner::loop_execution::{
        delivery_for_replay, direct_goal_for_replay as direct,
    };
    let mut s = parent();
    let mut event = dispatch(&mut s, 1);
    let call = &mut s.messages[1].tool_calls.as_mut().unwrap()[0];
    let mut args: serde_json::Value = serde_json::from_str(&call.function.arguments).unwrap();
    args["goal"] = json!({"scope":"standalone","ready_from":{"task_version":1,"targets":["J"],"verify_results":true}});
    call.function.arguments = args.to_string();
    let payload = json!({"host_verified_tasks":10,"target_results":{"J":"707"}});
    let SessionMessageBody::RuntimeInstruction(ref mut instruction) = event.body else {
        unreachable!()
    };
    let reference =
        RootFinalMessageReference::capture(&Message::assistant(payload.to_string(), None)).unwrap();
    instruction.data.as_mut().unwrap()["final_message"] = json!(reference);
    instruction.provider_message = Some(bamboo_domain::SessionProviderMessage {
        content: instruction.content.clone().unwrap(),
        metadata: serde_json::Map::from_iter([("verified_goal_result_v1".into(), payload)]),
        never_compress: false,
    });
    let mut stale = s.clone();
    let mut wrong = event.clone();
    if let SessionMessageBody::RuntimeInstruction(body) = &mut wrong.body {
        body.data.as_mut().unwrap()["inputs"][0]["generation"] = json!(2);
    }
    let stale_batch = admit(&mut stale, vec![wrong]);
    assert!(direct(&stale, &stale_batch).is_none());
    let notices = admit(&mut s, vec![event]);
    assert_eq!(direct(&s, &notices).as_deref(), Some("PASS J=707"));
    let mut mixed = notices.clone();
    mixed.push(Message::user("Stop and inspect."));
    assert!(direct(&s, &mixed).is_none());
    let display = delivery_for_replay(&s, &notices);
    assert_eq!(display.content, "PASS J=707");
    s.add_message(display);
    assert!(direct(&s, &notices).is_none());
    assert!(WorkerBoard::read(&s, s.messages.len())
        .pending_goal_reports(&s)
        .is_empty());
}
