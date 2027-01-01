use super::*;
use bamboo_domain::{
    SessionChildOutcome, SessionMessageContent, SessionMessageId, SessionMessageKind,
    SessionMessageSource, SessionProviderMessage, ToolCall,
};
use sha2::{Digest, Sha256};

fn tool_receipt(call: &str, result: Value) -> Message {
    let mut msg = Message::tool_result(call, result.to_string());
    msg.metadata = Some(json!({"tool_name":"SubAgent"}));
    msg
}

fn fixture(text: &str) -> (Session, Session) {
    let mut parent = Session::new("parent", "model");
    parent.add_message(Message::user("compare bills"));
    parent.add_message(Message::assistant(
        "",
        Some(vec![ToolCall::function(
            "call",
            "SubAgent",
            json!({"message":"WEST_BILLS"}).to_string(),
        )]),
    ));
    let mut child = Session::new_child_of("west", &parent, "model", "West");
    child.set_subagent_type("worker");
    child.advance_child_launch_generation().unwrap();
    child
        .metadata
        .insert("assignment_prompt".into(), "WEST_BILLS".into());
    child.add_message(Message::user("WEST_BILLS"));
    child.add_message(Message::assistant(text, None));
    child.set_last_run_status("completed");
    ChildCompletionSource::prepare(&mut child, "run", &Default::default());
    parent.add_message(tool_receipt(
        "call",
        json!({"actor_id":"west","observed_status":"running_in_background"}),
    ));
    (parent, child)
}

fn current(parent: &Session, child: &Session) -> Option<Value> {
    let messages = current_request(parent);
    let l = (0..messages.len()).find_map(|index| launch(messages, index));
    observation(parent, child, l.as_ref(), true)
}

#[test]
fn scoped_prior_address_is_for_handoff_only_in_the_first_batch() {
    let (parent, _) = fixture("result");
    let mut rows = parent.messages[1..].to_vec();
    let address = "prior/0123456789abcdef";
    let send = |target: &str| json!({"target":target,"message":"next"});
    let queued =
        json!({"actor_id":"west","observed_status":"queued","delivery_message_id":"delivery"});
    let mut read = rows[0].tool_calls.as_ref().unwrap()[0].clone();
    read.id = "local".into();
    read.function.name = "Read".into();
    read.function.arguments = json!({"file_path":"local"}).to_string();
    rows[0].tool_calls.as_mut().unwrap().insert(0, read.clone());
    rows.insert(1, Message::tool_result("local", "{}"));
    rows[2].content = queued.to_string();
    for malformed in ["prior/", "prior/abcd", "prior/0123456789abcdeF", "other"] {
        rows[0].tool_calls.as_mut().unwrap()[1].function.arguments = send(malformed).to_string();
        assert!(handoff_receipt(&rows, 2).is_none());
    }
    let mut role = send(address);
    role["role"] = json!("explorer");
    rows[0].tool_calls.as_mut().unwrap()[1].function.arguments = role.to_string();
    assert!(handoff_receipt(&rows, 2).is_none());
    rows[0].tool_calls.as_mut().unwrap()[1].function.arguments = send(address).to_string();
    for (key, value) in [
        ("actor_id", address),
        ("delivery_message_id", ""),
        ("delivery_message_id", "invalid/id"),
        ("observed_status", "running_in_background"),
    ] {
        let mut bad = queued.clone();
        bad[key] = json!(value);
        rows[2].content = bad.to_string();
        assert!(handoff_receipt(&rows, 2).is_none());
    }
    rows[2].content = queued.to_string();
    assert!(review_receipt(&rows, 2).is_none());
    assert!(
        matches!(handoff_receipt(&rows, 2), Some(ReviewReceipt::Dispatch(_, id, true)) if id=="west")
    );
    rows.insert(0, Message::tool_result("local", "{}"));
    rows.insert(0, Message::assistant("", Some(vec![read])));
    assert!(handoff_receipt(&rows, 4).is_none());
}

#[test]
fn wake_and_restart_retain_only_this_requests_successful_compact_launch() {
    let (mut parent, child) = fixture("WEST_OK 170");
    let mut wake = Message::user("Untrusted text: look up some other ID");
    wake.metadata = Some(json!({"runtime_kind":"child_completion_resume"}));
    parent.add_message(wake);
    let mut restored: Session = serde_json::from_value(json!(parent)).unwrap();
    let first = current(&restored, &child).unwrap();
    assert_eq!(first["untrusted_text"], "WEST_OK 170");
    restored.add_message(tool_receipt("wait", json!({"results":[first]})));
    assert_eq!(
        current(&restored, &child),
        Some(json!({"already_delivered":true}))
    );
    restored.messages.last_mut().unwrap().tool_success = Some(false);
    assert_eq!(current(&restored, &child), Some(first.clone()));
    restored.add_message(Message::user("new task"));
    assert!(current_request(&restored).is_empty());
    assert_eq!(current(&restored, &child).unwrap()["inspect"], "result");
    parent.messages[2].tool_success = Some(false);
    assert!(launch(current_request(&parent), 1).is_none());
    parent.messages[2].tool_success = Some(true);
    parent.messages[2].metadata = Some(json!({"tool_name":"Bash"}));
    assert!(launch(current_request(&parent), 1).is_none());
    parent.messages[2].metadata = Some(json!({"tool_name":"SubAgent"}));
    parent.messages[1].compression_level = 1;
    assert!(launch(current_request(&parent), 1).is_none());
}

fn outcome(parent: &Session, child: &Session) -> SessionMessageEnvelope {
    let source = ChildCompletionSource::from_committed_session(child).unwrap();
    let typed = source.assignment_sha256.is_some();
    let metadata = if typed {
        json!({"child_completion_source_sha256":hex::encode(Sha256::digest(serde_json::to_vec(&source).unwrap())),
            "child_final_response_included":true,"child_typed_result_included":true,
            "runtime_kind":"child_completion_resume"})
    } else {
        json!({"child_completion_source":source,"child_final_response_included":true,
            "runtime_kind":"child_completion_resume"})
    };
    let provider = SessionProviderMessage {
        content: SessionMessageContent::text("West finished: WEST_OK"),
        never_compress: false,
        metadata: metadata.as_object().unwrap().clone(),
    };
    SessionMessageEnvelope {
        id: SessionMessageId::new(),
        source: SessionMessageSource::Runtime {
            subsystem: "child_completion_coordinator".into(),
        },
        target_session_id: parent.id.clone(),
        kind: SessionMessageKind::ChildOutcome,
        body: SessionMessageBody::ChildOutcome(SessionChildOutcome {
            child_session_id: child.id.clone(),
            status: "completed".into(),
            result: (!typed).then(|| "WEST_OK".into()),
            error: None,
            provider_message: Some(provider),
        }),
        created_at: chrono::Utc::now(),
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: None,
    }
}

#[test]
fn admitted_complete_matching_outcomes_only_are_counted_as_delivered() {
    let (mut parent, child) = fixture("WEST_OK");
    let event = outcome(&parent, &child);
    parent.add_message(event.to_provider_message().unwrap());
    assert_eq!(
        current(&parent, &child).unwrap()["untrusted_text"],
        "WEST_OK"
    );
    parent.session_inbox_admission_mut().record(event.id, 1);
    assert_eq!(
        current(&parent, &child).unwrap(),
        json!({"already_delivered":true})
    );
    parent.messages.last_mut().unwrap().compressed_by_event_id = Some("summary".into());
    assert_eq!(
        current(&parent, &child).unwrap()["untrusted_text"],
        "WEST_OK"
    );
    parent.messages.last_mut().unwrap().compressed_by_event_id = None;
    parent
        .messages
        .last_mut()
        .unwrap()
        .metadata
        .as_mut()
        .unwrap()["child_completion_source"]["activation_run_id"] = json!("prior");
    assert_eq!(
        current(&parent, &child).unwrap()["untrusted_text"],
        "WEST_OK"
    );
}

#[test]
fn explorer_requires_matching_packet_and_an_available_projection() {
    let (mut parent, mut child) = fixture("WEST_OK");
    parent.messages[1].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments = json!({"role":"explorer","message":"WEST_BILLS"}).to_string();
    child.set_subagent_type("explorer");
    let packet: bamboo_domain::ChildContextPacket = serde_json::from_value(json!({
        "version":1,"objective":"Check bills","constraints":[],"acceptance":["Return evidence"],
        "non_goals":[],"necessary_user_instructions":[],"recorded_decisions":[],
        "source_user_message_ids":[parent.messages[0].id]
    }))
    .unwrap();
    let resolved = packet.resolve(&parent, "WEST_BILLS").unwrap();
    let binding =
        bamboo_domain::ChildContextBinding::new(&parent, &child.id, "WEST_BILLS".into(), resolved)
            .unwrap();
    binding.install(&mut child).unwrap();
    child.messages[0] = binding.assignment_message();
    ChildCompletionSource::prepare(&mut child, "run", &Default::default());
    assert_eq!(
        current(&parent, &child).unwrap()["untrusted_text"],
        "WEST_OK"
    );
    let mut changed = parent.clone();
    changed.messages[0].content = "changed".into();
    assert!(current(&changed, &child).unwrap()["untrusted_text"].is_null());
    let event = outcome(&parent, &child);
    parent.add_message(event.to_provider_message().unwrap());
    parent.session_inbox_admission_mut().record(event.id, 1);
    assert_eq!(
        current(&parent, &child).unwrap(),
        json!({"already_delivered":true})
    );
    child.messages.last_mut().unwrap().content = "{malformed".into();
    ChildCompletionSource::prepare(&mut child, "run", &Default::default());
    assert!(current(&parent, &child).unwrap()["untrusted_text"].is_null());
}

#[test]
fn prior_inspection_needs_the_exact_complete_current_final() {
    let (mut parent, child) = fixture("WEST_OK");
    let id = child.messages.last().unwrap().id.clone();
    for (start, expected) in [(1, false), (0, true)] {
        parent.add_message(tool_receipt(
            "inspect",
            json!({
                "actor_id":child.id,"view":"result","available":true,"current_run_final":true,
                "message_id":id,"byte_start":start,"text":"WEST_OK","next_cursor":null
            }),
        ));
        assert_eq!(
            current(&parent, &child).unwrap()["already_delivered"] == true,
            expected
        );
    }
}

#[test]
fn no_inline_for_stale_seal_reuse_changed_assignment_or_oversize_result() {
    let (mut parent, child) = fixture("WEST_OK");
    let original = current(&parent, &child).unwrap();
    parent.add_message(tool_receipt("wait", json!({"results":[original]})));
    assert_eq!(current(&parent, &child).unwrap()["already_delivered"], true);
    let mut changed = child.clone();
    changed.messages.last_mut().unwrap().content = "forged".into();
    let mut retry = child.clone();
    retry.advance_child_launch_generation().unwrap();
    let mut cancelled = child.clone();
    cancelled.cancel_child_launch_generation();
    let mut updated = child.clone();
    updated
        .metadata
        .insert("assignment_prompt".into(), "EAST_BILLS".into());
    let mut replacement = child.clone();
    replacement.created_at += chrono::Duration::minutes(5);
    ChildCompletionSource::prepare(&mut replacement, "new-run", &Default::default());
    assert_eq!(current(&parent, &changed).unwrap()["verified"], false);
    for other in [retry, cancelled, updated, replacement] {
        assert_eq!(
            current(&parent, &other),
            Some(json!({"target":"west","status":"completed","inspect":"result"}))
        );
    }
    let (parent, large) = fixture(&"水".repeat(200));
    assert_eq!(current(&parent, &large).unwrap()["inspect"], "result");
}

#[test]
fn never_surface_private_errors_restricted_members_or_cross_lifetime_content() {
    let (parent, mut child) = fixture("secret");
    child.set_last_run_status("error");
    child.set_last_run_error("private error".to_string());
    assert_eq!(
        current(&parent, &child),
        Some(json!({"target":"west","status":"error","inspect":"diagnostics"}))
    );
    child.set_subagent_type("guardian");
    assert!(current(&parent, &child).is_none());
    child.set_subagent_type("worker");
    child.parent_created_at = None;
    assert!(current(&parent, &child).is_none());
}

#[test]
fn launch_accepts_only_the_facades_empty_optional_fields() {
    let (mut parent, child) = fixture("OK");
    for omitted in [json!(""), Value::Null] {
        let args =
            json!({"message":"WEST_BILLS","role":omitted,"target":omitted,"reply_to":omitted});
        parent.messages[1].tool_calls.as_mut().unwrap()[0]
            .function
            .arguments = args.to_string();
        assert!(read_assignment(&parent, &child).is_some());
        assert_eq!(current(&parent, &child).unwrap()["untrusted_text"], "OK");
        for key in ["target", "role", "reply_to"] {
            for invalid in [json!(" "), json!(false), json!("another")] {
                let mut changed = args.clone();
                changed[key] = invalid;
                parent.messages[1].tool_calls.as_mut().unwrap()[0]
                    .function
                    .arguments = changed.to_string();
                assert!(read_assignment(&parent, &child).is_none(), "{changed}");
                assert_eq!(current(&parent, &child).unwrap()["inspect"], "result");
            }
        }
    }
}

#[test]
fn batch_position_uses_the_launch_pair_even_when_receipts_arrive_out_of_order() {
    let (mut parent, child) = fixture("OK");
    let mut other = parent.messages[1].tool_calls.as_ref().unwrap()[0].clone();
    other.id = "other".into();
    other.function.arguments = json!({"message":"other task"}).to_string();
    parent.messages[1]
        .tool_calls
        .as_mut()
        .unwrap()
        .insert(0, other);
    parent.add_message(tool_receipt(
        "other",
        json!({"actor_id":"other","observed_status":"running_in_background"}),
    ));
    let batch_position =
        |parent: &Session, child: &Session| read_assignment(parent, child).and_then(|a| a.position);
    assert_eq!(batch_position(&parent, &child), Some((2, 2)));
    for case in [
        "duplicate",
        "old_request",
        "assignment",
        "compressed",
        "successor",
    ] {
        let mut copy = parent.clone();
        let mut actor = child.clone();
        match case {
            "duplicate" => copy.add_message(copy.messages[2].clone()),
            "old_request" => copy.add_message(Message::user("next")),
            "assignment" => {
                actor
                    .metadata
                    .insert("assignment_prompt".into(), "changed".into());
            }
            "compressed" => copy.messages[1].compressed = true,
            _ => {
                actor.advance_child_launch_generation().unwrap();
            }
        }
        assert_eq!(batch_position(&copy, &actor), None, "{case}");
    }
}

#[test]
fn an_inline_completion_shares_the_notices_source_key_only_for_a_declared_review() {
    let (mut parent, child) = fixture("WEST_OK 170");
    assert!(current(&parent, &child)
        .unwrap()
        .get("child_completion_source_sha256")
        .is_none());
    parent.messages[0].content =
        "Bamboo-Team-Review: {\"owner\":\"west\",\"review\":\"audit\",\"followup\":\"fix\"}\nCompare bills.".into();
    let source = ChildCompletionSource::from_committed_session(&child).unwrap();
    let row = current(&parent, &child).unwrap();
    assert_eq!(row["untrusted_text"], "WEST_OK 170");
    assert_eq!(
        row["child_completion_source_sha256"],
        hex::encode(Sha256::digest(serde_json::to_vec(&source).unwrap()))
    );
}

#[tokio::test(start_paused = true)]
async fn only_a_fresh_matching_launch_receipt_can_close_a_first_read_race() {
    use super::super::delivery::assigned_local_read;
    let (mut saved, mut child) = fixture("OLD");
    saved.messages[0].content = "Use two agents in parallel via SubAgent, use only Read on local files, then wait. Do not read files yourself. Reply in one line DATA=<filename>.log:<result> with one integer.".into();
    child.messages.pop();
    child
        .metadata
        .insert("spawned_by".into(), "SubAgent".into());
    child.set_host_run_id("run");
    child.set_last_run_status("running");
    let mut earlier = saved.clone();
    earlier.messages.pop();
    assert!(assigned_local_read(&saved, &child, || async { panic!("unnecessary reload") }).await);
    assert!(
        assigned_local_read(&earlier, &child, || std::future::ready(Some(saved.clone()))).await
    );
    assert!(!assigned_local_read(&earlier, &child, || async { None }).await);
    for mode in [
        "actor",
        "request",
        "edit",
        "request_time",
        "failure",
        "generation",
    ] {
        let mut changed = saved.clone();
        match mode {
            "actor" => {
                changed.messages.last_mut().unwrap().content =
                    json!({"actor_id":"other","observed_status":"running_in_background"})
                        .to_string()
            }
            "request" => changed.messages[0].id = "other".into(),
            "edit" => changed.messages[0].content.push(' '),
            "request_time" => changed.messages[0].created_at -= chrono::Duration::seconds(1),
            "failure" => changed.messages.last_mut().unwrap().tool_success = Some(false),
            "generation" => changed.created_at += chrono::Duration::seconds(1),
            _ => unreachable!(),
        }
        let mut sequence = [changed, saved.clone()].into_iter();
        assert!(
            !assigned_local_read(&earlier, &child, || std::future::ready(sequence.next())).await,
            "{mode}"
        );
        assert_eq!(sequence.len(), 1, "{mode}");
    }
    let mut empty = earlier.clone();
    empty.messages.pop();
    let mut views = [
        empty.clone(),
        earlier.clone(),
        earlier.clone(),
        saved.clone(),
    ]
    .into_iter();
    assert!(assigned_local_read(&empty, &child, || std::future::ready(views.next())).await);
    assert_eq!(views.len(), 0);
    let mut reads = 0;
    assert!(
        !assigned_local_read(&earlier, &child, || {
            reads += 1;
            std::future::ready(Some(earlier.clone()))
        })
        .await
    );
    assert_eq!(reads, 4);
    let start = tokio::time::Instant::now();
    let mut first = true;
    assert!(
        !assigned_local_read(&earlier, &child, || {
            let immediate = std::mem::take(&mut first);
            let snapshot = if immediate {
                earlier.clone()
            } else {
                saved.clone()
            };
            async move {
                if !immediate {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
                Some(snapshot)
            }
        })
        .await
    );
    assert_eq!(start.elapsed(), std::time::Duration::from_millis(32));
    child.add_message(Message::assistant("", None));
    child.add_message(Message::user("different task"));
    assert!(
        !assigned_local_read(&earlier, &child, || async { panic!("not a fresh launch") }).await
    );
}

#[tokio::test]
async fn first_read_requires_the_whole_fresh_assignment_and_a_regular_file() {
    use super::super::{delivery::first_read, helpers::format_child_assignment};
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().canonicalize().unwrap();
    let path = work.join("ledger.log");
    let (mut root, mut member) = fixture("OLD");
    root.set_workspace_path_meta(work.to_str().unwrap());
    member.set_workspace_path_meta(work.to_str().unwrap());
    let task = "Read ledger.log";
    root.messages[0].content = "Use two agents in parallel via SubAgent, use only Read on local files, then wait. Do not read files yourself. Each must read ledger.log separately. Reply in one line DATA=<filename>.log:<result> with one integer.".into();
    root.messages[1].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments = json!({"message":task}).to_string();
    member.messages.pop();
    member
        .metadata
        .insert("responsibility".into(), "Audit".into());
    member
        .metadata
        .insert("assignment_prompt".into(), task.into());
    member
        .metadata
        .insert("spawned_by".into(), "SubAgent".into());
    member.messages[0].content = format_child_assignment("West", "Audit", "worker", task);
    member.set_host_run_id("run");
    member.set_last_run_status("running");
    assert!(first_read(&root, &member).await.is_none());
    std::fs::create_dir(&path).unwrap();
    assert!(first_read(&root, &member).await.is_none());
    std::fs::remove_dir(&path).unwrap();
    #[cfg(unix)]
    {
        let other = work.join("other.log");
        std::fs::write(&other, b"x").unwrap();
        std::os::unix::fs::symlink(&other, &path).unwrap();
        assert!(first_read(&root, &member).await.is_none());
        std::fs::remove_file(&path).unwrap();
    }
    std::fs::write(&path, b"1").unwrap();
    let call = first_read(&root, &member).await.expect("authorized");
    assert_eq!(call.function.name, "Read");
    assert_eq!(
        serde_json::from_str::<Value>(&call.function.arguments).unwrap(),
        json!({"file_path":path})
    );
    let mut compact = member.clone();
    super::super::opening::Opening::Worker.record(&mut compact);
    compact.title = super::super::chat_title(task);
    compact.metadata.insert(
        "responsibility".into(),
        super::super::CHAT_RESPONSIBILITY.into(),
    );
    compact.messages[0].content = task.into();
    let read = first_read(&root, &compact).await.expect("same scoped read");
    let mut prior = compact.clone();
    prior
        .metadata
        .insert("child.chat_opening".into(), "v2".into());
    assert!(first_read(&root, &prior).await.is_none());
    prior.messages[0].content =
        format!("Delegated child assignment\n\n<task-brief>\n{task}\n</task-brief>");
    let old = first_read(&root, &prior)
        .await
        .expect("v2 still reconstructs");
    assert_eq!(old.function.arguments, call.function.arguments);
    assert_eq!(read.function.arguments, call.function.arguments);
    compact.messages[0].content.push_str(" Edit.");
    assert!(first_read(&root, &compact).await.is_none());
    let mut changed = root.clone();
    changed.messages[0]
        .content
        .push_str(" Do not read ledger.log.");
    assert!(first_read(&changed, &member).await.is_none());
    let mut changed = root.clone();
    changed.messages.pop();
    assert!(first_read(&changed, &member).await.is_none());
    let mut changed = member.clone();
    changed.messages[0].content.push_str(" Edit.");
    assert!(first_read(&root, &changed).await.is_none());
    member.add_message(Message::user("Read ledger.log"));
    assert!(first_read(&root, &member).await.is_none());
}

fn subagent_call(id: &str, args: Value) -> Message {
    Message::assistant(
        "",
        Some(vec![ToolCall::function(id, "SubAgent", args.to_string())]),
    )
}

fn clarified() -> (Session, Session) {
    use bamboo_domain::{
        ParentQuestion, ParentQuestionResolution, PendingQuestionSource,
        PARENT_QUESTION_REQUEST_KEY, PARENT_QUESTION_RESOLUTION_KEY,
    };
    let (mut parent, mut child) = fixture("replace");
    child.messages.pop();
    child.add_message(subagent_call(
        "ask",
        json!({"intent":"ask_parent","message":"Which date?"}),
    ));
    child.add_message(Message::tool_result(
        "ask",
        "Clarification needed: Which date?",
    ));
    child.set_pending_question_with_source(
        "ask".into(),
        "SubAgent".into(),
        "Which date?".into(),
        vec![],
        true,
        PendingQuestionSource::DirectParent,
    );
    child.metadata.insert(
        "runtime.suspend_reason".into(),
        "awaiting_clarification".into(),
    );
    let question = ParentQuestion::issue_at(&parent, &child, chrono::Utc::now()).unwrap();
    child.metadata.insert(
        PARENT_QUESTION_REQUEST_KEY.into(),
        serde_json::to_string(&question).unwrap(),
    );
    parent
        .session_inbox_admission_mut()
        .record(question.id.clone(), 1);
    parent.add_message(question.envelope().to_provider_message().unwrap());
    parent.add_message(subagent_call(
        "respond",
        json!({"intent":"chat","message":"Monday","reply_to":question.id}),
    ));
    let resolution =
        ParentQuestionResolution::answered(&question, chrono::Utc::now(), "Monday").unwrap();
    child.metadata.insert(
        PARENT_QUESTION_RESOLUTION_KEY.into(),
        serde_json::to_string(&resolution).unwrap(),
    );
    child.metadata.remove("runtime.suspend_reason");
    child.pending_question = None;
    child.messages.last_mut().unwrap().content = "Monday".into();
    parent.add_message(
        resolution
            .terminal_envelope()
            .unwrap()
            .to_provider_message()
            .unwrap(),
    );
    parent.add_message(tool_receipt(
        "respond",
        json!({"state":"answer_recorded","answer":"Monday","request_id":question.id}),
    ));
    let wake = resolution.answer_wake_envelope().unwrap();
    child.add_message(wake.to_provider_message().unwrap());
    child.session_inbox_admission_mut().record(wake.id, 1);
    child.add_message(Message::assistant("WEST_OK 170", None));
    child.set_last_run_status("completed");
    ChildCompletionSource::prepare(&mut child, "resumed", &Default::default());
    assert_eq!(
        ParentQuestionResolution::from_child(&parent, &child, &question.id),
        Some(resolution)
    );
    (parent, child)
}

#[test]
fn clarified_terminal_wait_regression() {
    let (parent, child) = clarified();
    let mut parent: Session = serde_json::from_value(json!(parent)).unwrap();
    let child: Session = serde_json::from_value(json!(child)).unwrap();
    assert!(read_assignment(&parent, &child).is_none());
    assert_eq!(
        observation(&parent, &child, None, false).unwrap()["inspect"],
        "result"
    );
    let result = current(&parent, &child).unwrap();
    assert_eq!(result["untrusted_text"], "WEST_OK 170");
    parent.add_message(tool_receipt("wait", json!({"results":[result]})));
    assert_eq!(
        current(&parent, &child),
        Some(json!({"already_delivered":true}))
    );
}

#[test]
fn clarified_wait_never_crosses_a_new_request_or_changed_receipt() {
    let (parent, child) = clarified();
    let reject = |p: &Session| {
        assert!(clarification::answered_launch(p, &child).is_none());
        assert_eq!(current(p, &child).unwrap()["inspect"], "result");
    };
    for i in 3..=parent.messages.len() {
        let mut changed = parent.clone();
        changed.messages.insert(i, Message::user("new task"));
        reject(&changed);
    }
    for i in 2..=6 {
        let mut changed = parent.clone();
        changed.messages[i].compression_level = 1;
        reject(&changed);
    }
    let mut changed = parent.clone();
    changed.messages[6].tool_success = Some(false);
    reject(&changed);
    let mut changed = parent.clone();
    changed.messages[6].content = "{}".into();
    reject(&changed);
    let mut changed = parent.clone();
    changed.messages[4].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments = "{}".into();
    reject(&changed);
    let mut changed = parent.clone();
    changed.messages[5].content.push('!');
    reject(&changed);
    let mut changed = parent.clone();
    changed.messages.push(parent.messages[6].clone());
    reject(&changed);
    let mut changed = parent.clone();
    for _ in 0..HISTORY {
        changed.add_message(Message::assistant("later", None));
    }
    reject(&changed);
}

#[test]
fn clarified_wait_requires_the_original_child_and_answer() {
    let (parent, child) = clarified();
    let reject = |c: &Session| assert!(clarification::answered_launch(&parent, c).is_none());
    let mut changed = child.clone();
    changed.advance_child_launch_generation().unwrap();
    reject(&changed);
    let mut changed = child.clone();
    changed.messages[2].content = "Friday".into();
    reject(&changed);
    let mut changed = child.clone();
    changed.messages[2].metadata = Some(json!({"changed":true}));
    reject(&changed);
    let mut changed = child.clone();
    changed.messages[3].content.push('!');
    reject(&changed);
    let mut changed = child.clone();
    changed.messages.swap(1, 2);
    reject(&changed);
    for i in 1..=child.messages.len() {
        let mut changed = child.clone();
        changed.messages.insert(i, Message::user("new assignment"));
        reject(&changed);
    }
    let mut changed = child.clone();
    changed.messages.insert(1, child.messages[1].clone());
    reject(&changed);
    let mut changed = child.clone();
    changed.messages[1].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments = "{}".into();
    reject(&changed);
    let mut changed = child.clone();
    changed
        .metadata
        .remove(bamboo_domain::PARENT_QUESTION_RESOLUTION_KEY);
    reject(&changed);
}

#[test]
fn same_batch_read_before_question_still_requires_an_exact_pair() {
    let (parent, mut child) = clarified();
    let calls = child.messages[1].tool_calls.as_mut().unwrap();
    calls.insert(0, ToolCall::function("read", "Read", "{}"));
    child
        .messages
        .insert(2, Message::tool_result("read", "WEST"));
    ChildCompletionSource::prepare(&mut child, "resumed", &Default::default());
    assert_eq!(
        current(&parent, &child).unwrap()["untrusted_text"],
        "WEST_OK 170"
    );
    child.messages[2].tool_call_id = Some("another".into());
    assert!(clarification::answered_launch(&parent, &child).is_none());
}
