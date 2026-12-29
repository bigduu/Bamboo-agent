use super::super::{build_request_envelope_with_context_hashes, team_timing};
use super::*;
use crate::session_app::child_completion_coordinator::read_notice_parent;
use bamboo_domain::{CapabilityLoadingMode, SessionMessageEnvelope};
use bamboo_llm::{PromptIR, SegmentRole};
use serde_json::json;
use std::io::{Read, Seek};

fn proposal(name: &str, args: serde_json::Value) -> ToolCall {
    ToolCall {
        id: format!("private-call-{name}"),
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: args.to_string(),
        },
    }
}

fn input(root: &mut Session, n: u64) {
    let input = SessionMessageEnvelope::user_input(&root.id, "private-input");
    root.add_message(input.to_provider_message().unwrap());
    root.session_inbox_admission_mut().record(input.id, n);
}

pub(super) fn fixture() -> Session {
    let mut root = read_notice_parent("private-answer", true, 0);
    let report = root.messages.pop().unwrap();
    let metadata = report.metadata.as_ref().unwrap();
    root.messages.clear();
    *root.session_inbox_admission_mut() = Default::default();
    input(&mut root, 1);
    let chat = proposal("SubAgent", json!({"message":"private-assignment"}));
    let call_id = chat.id.clone();
    root.add_message(Message::assistant("", Some(vec![chat])));
    let mut receipt = Message::tool_result(
        call_id,
        json!({
            "actor_id":metadata["child_session_id"], "observed_status":"running_in_background"
        })
        .to_string(),
    );
    receipt.metadata = Some(json!({"tool_name":"SubAgent","success":true}));
    root.add_message(receipt);
    root.session_inbox_admission_mut().record(
        serde_json::from_value(metadata["session_message"]["id"].clone()).unwrap(),
        2,
    );
    root.add_message(report);
    root
}

fn ir(root: &Session) -> PromptIR {
    build_request_envelope_with_context_hashes(
        &mut root.clone(),
        &browser_history_prepared(root),
        &test_config("system"),
        &[],
        &[],
        "test-model",
        CapabilityLoadingMode::LegacyFullCatalog,
        None,
        false,
        false,
        None,
        None,
    )
    .0
    .ir
}

fn trace(root: &Session, ir: &PromptIR) -> String {
    trace_calls(
        root,
        ir,
        &[
            proposal("SubAgent", json!({"message":"private-assignment"})),
            proposal("Read", json!({"file_path":"private-path"})),
            proposal(
                "SubAgent",
                json!({"intent":"chat","reply_to":"private-response","message":"private"}),
            ),
        ],
    )
}

fn trace_calls(root: &Session, ir: &PromptIR, calls: &[ToolCall]) -> String {
    let mut log = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_env_filter("bamboo.team_timing=debug")
        .with_writer(log.try_clone().unwrap())
        .finish();
    let id = uuid::Uuid::new_v4();
    tracing::subscriber::with_default(subscriber, || {
        if let Some(snapshot) = team_timing::capture(root, &test_config("system"), ir) {
            snapshot.request(id);
            team_timing::reply(id, calls, false);
        }
    });
    log.rewind().unwrap();
    let mut output = String::new();
    log.read_to_string(&mut output).unwrap();
    assert!(!output.contains("private"));
    if !output.is_empty() {
        assert_eq!(output.matches(&id.to_string()).count(), 2);
    }
    output
}

#[test]
fn team_timing_uses_projected_notices_and_current_turn_only() {
    let _lock = isolate_prompt_safe_env_cache_blocking();
    let mut root = fixture();
    let prompt = ir(&root);
    assert!(prompt
        .run(SegmentRole::ModelTranscript)
        .iter()
        .any(|r| r.content.contains("terminal_ref")));
    let output = trace(&root, &prompt);
    assert!(output.contains("known=true prior_replies=1 chat_receipts=1 reads_ok=0 reports=1 after_chat=1 history=0"),"{output}");
    assert!(output.contains("reads=1 chats=1 waits=0 mixed=true"));
    input(&mut root, 3);
    let next = trace(&root, &ir(&root));
    assert!(next.contains("known=true prior_replies=0 chat_receipts=0 reads_ok=0 reports=0 after_chat=0 history=1"),"{next}");
    root.set_root_orchestration_only(true).unwrap();
    assert!(trace(&root, &prompt).is_empty());
}

#[tokio::test]
async fn team_timing_is_opt_in_and_does_not_modify_the_dispatched_request() {
    let _lock = isolate_prompt_safe_env_cache().await;
    let baseline = fixture();
    let mut requests = Vec::new();
    for level in ["info", "debug"] {
        let mut log = tempfile::tempfile().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_env_filter(format!("bamboo.team_timing={level}"))
            .with_writer(log.try_clone().unwrap())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let mut root = baseline.clone();
        let llm = mock_llm(vec![
            LLMChunk::ToolCalls(vec![proposal("Read", json!({"file_path":"private-path"}))]),
            LLMChunk::Done,
        ]);
        let provider: Arc<dyn LLMProvider> = llm.clone();
        let (event_tx, _rx) = mpsc::channel(16);
        execute_llm_stream(
            &mut root,
            &test_config("system"),
            &provider,
            &browser_history_prepared(&baseline),
            &[],
            &LlmStreamFrame {
                event_tx: &event_tx,
                cancel_token: &CancellationToken::new(),
                session_id: &baseline.id,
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
        assert_eq!(root.messages, baseline.messages);
        requests.push(llm.requested_responses_body.lock().unwrap().take().unwrap());
        log.rewind().unwrap();
        let mut text = String::new();
        log.read_to_string(&mut text).unwrap();
        if level == "info" {
            assert!(text.is_empty());
        } else {
            assert_eq!(text.matches("team_request").count(), 1, "{text}");
            assert_eq!(text.matches("team_reply").count(), 1, "{text}");
            assert!(
                text.contains("reports=1 after_chat=1") && text.contains("reads=1 chats=0"),
                "{text}"
            );
            assert!(!text.contains("private"));
        }
    }
    assert_eq!(requests[0], requests[1]);
}

#[test]
fn team_timing_separates_earlier_reads_alternate_results_and_unrelated_members() {
    let _lock = isolate_prompt_safe_env_cache_blocking();
    let mut root = fixture();
    let report = root.messages.pop().unwrap();
    root.messages[2].content = json!({"actor_id":"another", "observed_status":"queued","delivery_message_id":"private-delivery"}).to_string();
    let call = root.messages[1]
        .tool_calls
        .as_mut()
        .unwrap()
        .first_mut()
        .unwrap();
    call.function.arguments =
        json!({"target":"another","message":"private-assignment"}).to_string();
    let before = trace(&root, &ir(&root));
    assert!(
        before.contains("chat_receipts=1 reads_ok=0 reports=0 after_chat=0"),
        "{before}"
    );
    let read = proposal("Read", json!({"file_path":"private-path"}));
    let wait = proposal("SubAgent", json!({"intent":"wait"}));
    let mut ok = Message::tool_result(&read.id, "private-content");
    ok.metadata = Some(json!({"tool_name":"Read","success":true}));
    let mut alternate = Message::tool_result(
        &wait.id,
        json!({"status":"already_satisfied","results":[{"untrusted_text":"private-inline"}]})
            .to_string(),
    );
    alternate.metadata = Some(json!({"tool_name":"SubAgent","success":true}));
    root.add_message(Message::assistant("", Some(vec![read, wait])));
    root.add_message(ok);
    root.add_message(alternate);
    root.add_message(report);
    let after = trace(&root, &ir(&root));
    assert!(after.contains("prior_replies=2 chat_receipts=1 reads_ok=1 reports=1 after_chat=0 history=0 other_results=1"),"{after}");
}

#[test]
fn team_timing_after_chat_includes_late_reports_from_the_same_actor() {
    let _lock = isolate_prompt_safe_env_cache_blocking();
    let mut root = fixture();
    let report = &root.messages[3];
    let actor = report.metadata.as_ref().unwrap()["child_session_id"].clone();
    let later = report.created_at + chrono::Duration::seconds(5);
    // The committed report predates this follow-up, but appears after its
    // receipt in the transcript. It cannot be attributed to that assignment.
    root.messages[1].created_at = later;
    root.messages[1].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments = json!({"target":actor,"message":"private-newer"}).to_string();
    root.messages[2].created_at = later;
    root.messages[2].content =
        json!({"actor_id":actor,"observed_status":"queued","delivery_message_id":"private-newer"})
            .to_string();
    let output = trace(&root, &ir(&root));
    assert!(output.contains("reports=1 after_chat=1"), "{output}");
    root.messages[1..].rotate_right(1);
    let reversed = trace(&root, &ir(&root));
    assert!(reversed.contains("reports=1 after_chat=0"), "{reversed}");
}

#[test]
fn team_timing_bounds_whole_call_batches_and_skips_attachments() {
    let _lock = isolate_prompt_safe_env_cache_blocking();
    let raw_ir = |root: &Session| PromptIR {
        segments: vec![bamboo_llm::Segment::new(
            SegmentRole::ModelTranscript,
            root.messages.clone(),
        )],
        ..Default::default()
    };
    for (name, n, size) in [
        ("Read", 1, 65536),
        ("Other", 1, 65536),
        ("Read", 2, 32768),
        ("Other", 33, 1),
    ] {
        let mut root = Session::new("root", "model");
        input(&mut root, 1);
        let calls: Vec<_> = (0..n)
            .map(|i| {
                let mut call = proposal(name, json!({"file_path":"p".repeat(size)}));
                call.id = i.to_string();
                call
            })
            .collect();
        root.add_message(Message::assistant("", Some(calls.clone())));
        for call in &calls {
            let mut ok = Message::tool_result(&call.id, "private");
            ok.metadata = Some(json!({"tool_name":name,"success":true}));
            root.add_message(ok);
        }
        let output = trace_calls(&root, &raw_ir(&root), &calls);
        assert_eq!(output.matches("known=false").count(), 2, "{output}");
    }
    let mut root = Session::new("root", "model");
    let mut user = SessionMessageEnvelope::user_input(&root.id, "private");
    let bamboo_domain::SessionMessageBody::Content(content) = &mut user.body else {
        unreachable!()
    };
    content.parts.push(bamboo_domain::MessagePart::Text {
        text: "private".into(),
    });
    root.add_message(user.to_provider_message().unwrap());
    root.session_inbox_admission_mut().record(user.id, 1);
    let output = trace(&root, &raw_ir(&root));
    assert!(
        output.lines().next().unwrap().contains("known=false"),
        "{output}"
    );
}

#[test]
fn team_timing_fails_closed_on_missing_or_ambiguous_correlations() {
    let _lock = isolate_prompt_safe_env_cache_blocking();
    for case in [
        "changed",
        "duplicate",
        "unadmitted",
        "missing",
        "wrong_call",
        "compressed",
        "unproven",
        "wire_only",
        "duplicate_key",
        "oversize",
        "continuation",
    ] {
        let mut root = fixture();
        let mut prompt = ir(&root);
        let rows = &mut prompt
            .segments
            .iter_mut()
            .find(|s| s.role == SegmentRole::ModelTranscript)
            .unwrap()
            .messages;
        let index = rows
            .iter()
            .position(|r| r.id == root.messages[3].id)
            .unwrap();
        match case {
            "changed" => rows[index].content.push('x'),
            "duplicate" => rows.push(rows[index].clone()),
            "unadmitted" => *root.session_inbox_admission_mut() = Default::default(),
            "missing" => {
                rows.remove(index);
            }
            "wrong_call" => root.messages[2].tool_call_id = Some("other".into()),
            "compressed" => root.messages[3].compressed = true,
            "wire_only" => {
                root.messages.pop();
            }
            "duplicate_key" => {
                root.messages[1].tool_calls.as_mut().unwrap()[0]
                    .function
                    .arguments = r#"{"message":"a","message":"b"}"#.into();
                prompt = ir(&root);
            }
            "oversize" => {
                root.messages[1].tool_calls.as_mut().unwrap()[0]
                    .function
                    .arguments = json!({"message":"p".repeat(65536)}).to_string();
                prompt = ir(&root);
            }
            "continuation" => {
                prompt.continuation = Some(bamboo_llm::Continuation {
                    previous_response_id: "private".into(),
                    last_committed_assistant_id: None,
                })
            }
            "unproven" => {
                root.messages[3].metadata.as_mut().unwrap()["session_message"]["source"] =
                    json!({"type":"user"})
            }
            _ => unreachable!(),
        }
        let output = trace(&root, &prompt);
        assert!(
            output.contains("team_request") && output.contains("known=false"),
            "{case} {output}"
        );
    }
}
