use super::*;
use bamboo_domain::{
    FunctionCall, Message, SessionChildOutcome, SessionMessageContent, SessionMessageEnvelope,
    SessionMessageId, SessionMessageKind, SessionMessageSource, SessionProviderMessage, ToolCall,
};
use serde_json::{json, Value};

fn root() -> Session {
    let mut root = Session::new("root", "model");
    root.add_message(Message::user(
        "Bamboo-Team-Review: {\"owner\":\"build\",\"review\":\"lint\",\"followup\":\"fix\"}\nCheck independently.",
    ));
    root
}

fn blocked(root: &Session, args: Value) -> bool {
    rejection(root, Some("SubAgent"), &args.to_string()).is_some()
}

fn dispatch(root: &mut Session, label: &str, actor: &str, follow: bool) {
    let mut args = json!({"message": format!("[{label}] assignment")});
    let mut result = json!({"actor_id": actor, "observed_status":"running_in_background"});
    if follow {
        args["target"] = json!(actor);
        result["observed_status"] = json!("queued");
        result["delivery_message_id"] = json!("delivery");
    }
    // A provider may legitimately reuse the ID on another assistant turn.
    root.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "call".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "SubAgent".into(),
                arguments: args.to_string(),
            },
        }]),
    ));
    let mut receipt = Message::tool_result("call", result.to_string());
    receipt.metadata = Some(json!({"tool_name":"SubAgent"}));
    root.add_message(receipt);
}

fn outcome(root: &mut Session, actor: &str, key: char, truncated: bool) -> SessionMessageId {
    let provider = SessionProviderMessage {
        content:SessionMessageContent::text("untrusted worker claim"),
        metadata:json!({"runtime_kind":"child_completion_resume","hidden_from_ui":true,
              "child_session_id":actor, "child_status":"completed","child_final_response_included":true,
              "child_typed_result_included":true, "child_output_truncated":truncated,
              "child_completion_source_sha256":key.to_string().repeat(64)}).as_object().unwrap().clone(),
        never_compress:false,
    };
    let event = SessionMessageEnvelope {
        id: SessionMessageId::new(),
        source: SessionMessageSource::Runtime {
            subsystem: "child_completion_coordinator".into(),
        },
        target_session_id: root.id.clone(),
        kind: SessionMessageKind::ChildOutcome,
        body: SessionMessageBody::ChildOutcome(SessionChildOutcome {
            child_session_id: actor.to_owned(),
            status: "completed".into(),
            error: None,
            result: None,
            provider_message: Some(provider),
        }),
        created_at: chrono::Utc::now(),
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: None,
    };
    root.add_message(event.to_provider_message().unwrap());
    event.id
}

fn admit(root: &mut Session, actor: &str, key: char) {
    let id = outcome(root, actor, key, false);
    root.session_inbox_admission_mut().record(id, 1);
}

#[test]
fn review_requires_distinct_launch_receipts_and_a_new_outcome_from_the_owner() {
    let mut s = root();
    let update = json!({"message":"[fix] new work", "target":"alpha"});
    assert!(!blocked(&s, json!({"message":"[build] work"})));
    dispatch(&mut s, "build", "alpha", false);
    admit(&mut s, "alpha", 'a');
    assert!(blocked(&s, json!({"intent":"wait"})));
    assert!(blocked(&s, update.clone()));
    assert!(blocked(
        &s,
        json!({"target":"alpha","message":"[lint] review"})
    ));
    assert!(!blocked(&s, json!({"message":"[lint] review"})));
    dispatch(&mut s, "lint", "beta", false);
    assert!(!blocked(&s, json!({"intent":"wait","target":"beta"})));
    assert!(blocked(&s, update.clone()));
    admit(&mut s, "beta", 'b');
    assert!(blocked(&s, json!({"message":"[fix] new work"})));
    assert!(blocked(
        &s,
        json!({"message":"[fix] new work","target":"beta"})
    ));
    assert!(!blocked(&s, update.clone()));
    dispatch(&mut s, "fix", "alpha", true);
    assert!(blocked(&s, update));
    admit(&mut s, "alpha", 'a');
    assert!(!Review::current(&s).unwrap().unwrap().finished());
    admit(&mut s, "alpha", 'c');
    assert!(Review::current(&s).unwrap().unwrap().finished());
}

#[test]
fn incomplete_unauthorized_and_other_actors_do_not_release_review() {
    let mut s = root();
    dispatch(&mut s, "build", "a", false);
    dispatch(&mut s, "lint", "b", false);
    admit(&mut s, "a", '1');
    outcome(&mut s, "b", '2', false);
    admit(&mut s, "other", '3');
    let incomplete = outcome(&mut s, "b", '4', true);
    s.session_inbox_admission_mut().record(incomplete, 1);
    assert!(!Review::current(&s).unwrap().unwrap().reviewed());
    admit(&mut s, "b", '5');
    assert!(Review::current(&s).unwrap().unwrap().reviewed());
    s.messages.last_mut().unwrap().content.push('!');
    assert!(!Review::current(&s).unwrap().unwrap().reviewed());
}

#[test]
fn label_collisions_and_wrong_receipt_routes_fail_closed() {
    let mut s = root();
    dispatch(&mut s, "build", "a", false);
    dispatch(&mut s, "lint", "a", false);
    assert!(Review::current(&s).unwrap().is_err());
    let mut s = root();
    dispatch(&mut s, "fix", "unexpected", false);
    assert!(Review::current(&s).unwrap().is_err());
    let mut s = root();
    s.messages[0].content =
        "Bamboo-Team-Review: {\"owner\":\"a\",\"review\":\"a\",\"followup\":\"b\"}\nwork".into();
    assert!(Review::current(&s).unwrap().is_err());
    assert!(Plan::parse(
        "Bamboo-Team-Review: {\"owner\":\"a\",\"review\":\"x y\",\"followup\":\"b\"}\nwork"
    )
    .is_none());
}

#[test]
fn no_interference_with_ordinary_turns_inspection_or_other_tools() {
    let mut s = root();
    assert!(!blocked(
        &s,
        json!({"intent":"inspect","target":"worker","message":"result"})
    ));
    assert!(!blocked(
        &s,
        json!({"intent":"control","target":"worker","message":"cancel"})
    ));
    assert!(rejection(&s, Some("external::SubAgent"), "{}").is_none());
    let mut child = Session::new_child_of("child", &s, "model", "child");
    child.add_message(Message::user(s.messages[0].content.clone()));
    assert!(Review::current(&child).is_none());
    s.add_message(Message::user(
        "New conversation about Bamboo-Team-Review: {}",
    ));
    assert!(Review::current(&s).is_none());
    assert!(!blocked(&s, json!({"message":"ordinary assignment"})));
}

#[test]
fn plain_and_typed_completions_share_identity_and_are_scoped_to_the_parent() {
    let parent = root();
    let mut child = Session::new_child_of("alpha", &parent, "model", "worker");
    child.set_subagent_type("worker");
    child.advance_child_launch_generation().unwrap();
    child
        .metadata
        .insert("assignment_prompt".into(), "[build] task".into());
    child.add_message(Message::user("[build] task"));
    child.add_message(Message::assistant("work done", None));
    child.set_last_run_status("completed");
    ChildCompletionSource::prepare(&mut child, "run", &Default::default());
    let source = ChildCompletionSource::from_committed_session(&child).unwrap();
    let plain = json!({"child_completion_source": source});
    let digest = hex::encode(Sha256::digest(serde_json::to_vec(&source).unwrap()));
    let typed =
        json!({"child_typed_result_included":true, "child_completion_source_sha256":digest});
    let key = completion_key(&plain, "alpha", "root").unwrap();
    assert_eq!(completion_key(&typed, "alpha", "root"), Some(key));
    assert!(completion_key(&plain, "beta", "root").is_none());
    assert!(completion_key(&plain, "alpha", "other").is_none());
    assert!(completion_key(
        &json!({"child_typed_result_included":true}),
        "alpha",
        "root"
    )
    .is_none());
}

#[test]
fn malformed_plans_and_ambiguous_dispatches_cannot_satisfy_the_review() {
    let mut s = root();
    assert!(rejection(
        &s,
        Some("SubAgent"),
        r#"{"message":"[build] job","message":"[lint] job"}"#
    )
    .is_some());
    assert!(blocked(&s, json!({"message":"[build]"})));
    assert!(blocked(&s, json!({"message":"[other] work"})));
    assert!(blocked(&s, json!({"action":"spawn","prompt":"start"})));
    dispatch(&mut s, "build", "alpha", false);
    assert!(blocked(&s, json!({"message":"[build] again"})));
    s.messages.last_mut().unwrap().tool_success = Some(false);
    assert!(!blocked(&s, json!({"message":"[build] try again"})));
    for _ in 0..HISTORY {
        s.add_message(Message::assistant("old data", None));
    }
    assert!(Review::current(&s).unwrap().is_err());
    s.add_message(Message::user("ordinary new turn"));
    assert!(Review::current(&s).is_none());
}

fn wait_reply(s: &mut Session, target: &str, row: Value) {
    s.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "wait".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "SubAgent".into(),
                arguments: json!({"intent":"wait","target":target}).to_string(),
            },
        }]),
    ));
    let mut receipt = Message::tool_result(
        "wait",
        json!({"status":"no_active_children","results":[row]}).to_string(),
    );
    receipt.metadata = Some(json!({"tool_name":"SubAgent"}));
    s.add_message(receipt);
}

#[test]
fn a_completed_inline_wait_can_beat_the_inbox_but_a_late_duplicate_cannot_finish_the_next_job() {
    let mut s = root();
    dispatch(&mut s, "build", "alpha", false);
    dispatch(&mut s, "lint", "beta", false);
    admit(&mut s, "beta", 'b');
    let update = json!({"target":"alpha","message":"[fix] revise"});
    let row = json!({"target":"alpha","message_id":"answer","status":"completed",
                     "untrusted_text":"[fix] do not trust my claims",
                     "child_completion_source_sha256":"a".repeat(64)});
    for field in [
        "message_id",
        "child_completion_source_sha256",
        "untrusted_text",
        "status",
    ] {
        let mut incomplete = row.clone();
        incomplete.as_object_mut().unwrap().remove(field);
        wait_reply(&mut s, "alpha", incomplete);
        assert!(blocked(&s, update.clone()));
    }
    wait_reply(&mut s, "beta", row.clone());
    assert!(blocked(&s, update.clone()));
    wait_reply(&mut s, "alpha", row.clone());
    s.messages.last_mut().unwrap().tool_call_id = Some("unrelated".to_owned());
    assert!(blocked(&s, update.clone()));
    wait_reply(&mut s, "alpha", row.clone());
    assert!(!blocked(&s, update));
    dispatch(&mut s, "fix", "alpha", true);
    admit(&mut s, "alpha", 'a');
    wait_reply(&mut s, "alpha", row);
    assert!(!Review::current(&s).unwrap().unwrap().finished());
    admit(&mut s, "alpha", 'c');
    assert!(Review::current(&s).unwrap().unwrap().finished());
}

#[test]
fn a_review_wait_for_the_second_worker_releases_followup_even_if_its_notice_is_delayed() {
    let mut s = root();
    dispatch(&mut s, "build", "alpha", false);
    dispatch(&mut s, "lint", "beta", false);
    admit(&mut s, "alpha", 'a');
    wait_reply(
        &mut s,
        "beta",
        json!({"target":"beta","status":"completed","inspect":"result"}),
    );
    let update = json!({"target":"alpha","message":"[fix] revise"});
    assert!(blocked(&s, update.clone()));
    wait_reply(
        &mut s,
        "beta",
        json!({"target":"beta","status":"completed","message_id":"review",
        "untrusted_text":"result","child_completion_source_sha256":"b".repeat(64)}),
    );
    assert!(!blocked(&s, update));
}
