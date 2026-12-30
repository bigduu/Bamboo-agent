use super::*;
use bamboo_domain::ToolCall;
use serde_json::{json, Value};

fn member() -> Session {
    let mut child = Session::new_child("member", "parent", "model", "Member");
    child.root_session_id = "root".into();
    child.add_message(Message::user("assignment"));
    child
}

fn finish(child: &mut Session, run: &str) -> ChildCompletionSource {
    child.add_message(Message::assistant("done", None));
    child.set_host_run_id(run);
    child.set_last_run_status("completed");
    ChildCompletionSource::prepare(child, run, &HashSet::new());
    ChildCompletionSource::from_committed_session(child).unwrap()
}

fn receive(child: &mut Session, peer: &str, reply_to: Option<&str>) -> String {
    let seq = child.messages.len() as u64;
    let operation = format!("incoming-{seq}");
    let mut e = SessionMessageEnvelope::user_input(&child.id, "ordinary text");
    e.kind = SessionMessageKind::PeerMessage;
    e.source = SessionMessageSource::Session {
        session_id: peer.into(),
    };
    e.id = session_peer_message_id(
        peer,
        child.created_at,
        &child.id,
        child.created_at,
        &operation,
    );
    e.correlation_id = Some(operation);
    e.in_reply_to = reply_to.map(|id| SessionMessageId::parse(id).unwrap());
    e.thread_id = Some(reply_to.unwrap_or(e.id.as_str()).into());
    child.add_message(e.to_provider_message().unwrap());
    child
        .session_inbox_admission_mut()
        .record(e.id.clone(), seq);
    e.id.to_string()
}

fn pair(child: &mut Session, args: Value, body: Value) {
    let id = format!("call-{}", child.messages.len());
    let call = ToolCall::function(&id, "session_message", args.to_string());
    child.add_message(Message::assistant("", Some(vec![call])));
    let mut receipt = Message::tool_result(id, body.to_string());
    receipt.metadata = Some(json!({"success":true,"tool_name":"session_message"}));
    child.add_message(receipt);
}

fn post(child: &mut Session, peer: &str, reply_to: Option<&str>) -> String {
    let operation = format!("outgoing-{}", child.messages.len());
    let id = session_peer_message_id(
        &child.id,
        child.created_at,
        peer,
        child.created_at,
        &operation,
    )
    .to_string();
    let mut args = json!({"action":"send","scope":"current_user","target_session_id":peer,
        "operation_id":operation,"delivery_intent":"trigger_turn","message":"ordinary text"});
    if let Some(original) = reply_to {
        args["action"] = json!("reply");
        args["reply_to"] = json!(original);
    } else {
        args["peer_ref"] = json!("a".repeat(64));
    }
    pair(
        child,
        args,
        json!({"accepted":true,"admitted":true,"message_id":id,
        "inbox_generation":1,"activation":"activation_reserved","activation_error":null,
        "terminal":"not_observed"}),
    );
    id
}

#[test]
fn direct_exchange_accepts_a_return_leg_plus_a_new_question_and_a_final_return_alone() {
    let mut c = member();
    finish(&mut c, "initial");
    let starter = receive(&mut c, "peer", None);
    post(&mut c, "peer", Some(&starter));
    let first = post(&mut c, "peer", None);
    let old = finish(&mut c, "first");
    receive(&mut c, "peer", Some(&first));
    let question = receive(&mut c, "peer", None);
    pair(
        &mut c,
        json!({"action":"list_targets","scope":"current_user"}),
        json!({"targets":[]}),
    );
    post(&mut c, "peer", Some(&question));
    let next = post(&mut c, "peer", None);
    let current = finish(&mut c, "second");
    assert_eq!(
        current.independent_peer(&c, &old, c.created_at).as_deref(),
        Some("peer")
    );
    receive(&mut c, "peer", Some(&next));
    let end = finish(&mut c, "third");
    assert_eq!(
        end.independent_peer(&c, &current, c.created_at).as_deref(),
        Some("peer")
    );
    assert!(end.independent_peer(&c, &old, c.created_at).is_none());
}

#[test]
fn parent_requested_lookup_and_mixed_turns_keep_the_parent_informed() {
    for kind in [
        "initial",
        "update",
        "mixed",
        "control",
        "other_tool",
        "missing_reply",
        "sent_first",
    ] {
        let mut c = member();
        c.messages[0].content = "Ask the peer for the fact, then report back".into();
        if kind != "initial" {
            finish(&mut c, "initial");
        }
        if kind == "update" {
            c.add_message(Message::user("Ask the peer for another fact"));
        }
        let question = if matches!(kind, "initial" | "update") {
            None
        } else {
            Some(receive(&mut c, "peer", None))
        };
        if let Some(ref id) = question {
            if !matches!(kind, "missing_reply" | "sent_first") {
                post(&mut c, "peer", Some(id));
            }
        }
        match kind {
            "mixed" => c.add_message(Message::user("another task")),
            "control" => c.add_message(Message::system("control")),
            "other_tool" => pair(&mut c, json!({"action":"steer"}), json!({})),
            _ => (),
        }
        let id = post(&mut c, "peer", None);
        if kind == "sent_first" {
            post(&mut c, "peer", question.as_deref());
        }
        let old = finish(&mut c, "asked");
        receive(&mut c, "peer", Some(&id));
        let end = finish(&mut c, "fact");
        assert!(
            end.independent_peer(&c, &old, c.created_at).is_none(),
            "{kind}"
        );
    }
}

#[test]
fn every_new_question_needs_its_own_successful_reply_to_the_same_peer() {
    for (peer, target, expected) in [
        ("peer", "peer", true),
        ("peer", "other", false),
        ("parent", "parent", false),
        ("root", "root", false),
        ("member", "member", false),
    ] {
        let mut c = member();
        let old = finish(&mut c, "one");
        let question = receive(&mut c, peer, None);
        post(&mut c, target, Some(&question));
        let end = finish(&mut c, "two");
        assert_eq!(
            end.independent_peer(&c, &old, c.created_at).is_some(),
            expected
        );
    }
    for peer in ["other", "peer"] {
        let mut c = member();
        let old = finish(&mut c, "one");
        let first = receive(&mut c, peer, None);
        post(&mut c, peer, Some(&first));
        let second = receive(&mut c, "peer", None);
        post(
            &mut c,
            "peer",
            Some(if peer == "peer" { &first } else { &second }),
        );
        let end = finish(&mut c, "two");
        assert!(end.independent_peer(&c, &old, c.created_at).is_none());
    }
}

#[test]
fn unsolicited_or_mismatched_answers_cannot_end_a_parent_notification() {
    for prior in ["other", "peer"] {
        let mut c = member();
        finish(&mut c, "initial");
        let question = receive(&mut c, prior, None);
        post(&mut c, prior, Some(&question));
        let id = post(&mut c, prior, None);
        let old = finish(&mut c, "one");
        receive(
            &mut c,
            "peer",
            Some(if prior == "peer" { "unknown" } else { &id }),
        );
        let end = finish(&mut c, "two");
        assert!(end.independent_peer(&c, &old, c.created_at).is_none());
    }
}

#[test]
fn both_directions_require_the_actual_peer_lifetime_and_operation_receipts() {
    let mut c = member();
    let initial = finish(&mut c, "initial");
    let question = receive(&mut c, "peer", None);
    post(&mut c, "peer", Some(&question));
    let next = post(&mut c, "peer", None);
    let prior = finish(&mut c, "initial_peer_exchange");
    let birth = c.created_at;
    assert_eq!(
        prior.independent_peer(&c, &initial, birth).as_deref(),
        Some("peer")
    );
    assert!(prior
        .independent_peer(&c, &initial, birth - chrono::Duration::seconds(1))
        .is_none());
    receive(&mut c, "peer", Some(&next));
    let current = finish(&mut c, "return");
    assert_eq!(
        current.independent_peer(&c, &prior, birth).as_deref(),
        Some("peer")
    );
    for i in [4, 6] {
        let mut changed = c.clone();
        let mut receipt: Value = serde_json::from_str(&changed.messages[i].content).unwrap();
        receipt["message_id"] = json!(question);
        changed.messages[i].content = receipt.to_string();
        assert!(current.independent_peer(&changed, &prior, birth).is_none());
    }
}

#[test]
fn an_earlier_delivery_cannot_be_reused_as_a_new_reply() {
    let mut c = member();
    post(&mut c, "peer", None);
    let old = finish(&mut c, "one");
    let q = receive(&mut c, "peer", None);
    pair(
        &mut c,
        json!({"scope":"current_user","action":"reply","reply_to":q,
         "target_session_id":"peer","operation_id":"outgoing-1","message":"ordinary text",
         "delivery_intent":"trigger_turn"}),
        json!({}),
    );
    c.messages[6].content = c.messages[2].content.clone();
    let current = finish(&mut c, "two");
    assert!(current.independent_peer(&c, &old, c.created_at).is_none());
}

#[test]
fn changed_history_unproven_mail_and_unrelated_or_failed_tools_keep_parent_delivery() {
    let mut c = member();
    let previous = finish(&mut c, "one");
    let question = receive(&mut c, "peer", None);
    post(&mut c, "peer", Some(&question));
    let edits: &[fn(&mut Session)] = &[
        |s| s.messages[0].content.push('!'),
        |s| s.messages[1].content.push('!'),
        |s| s.messages[2].content.push('!'),
        |s| *s.session_inbox_admission_mut() = Default::default(),
        |s| s.messages[3].tool_calls.as_mut().unwrap()[0].function.name = "Read".into(),
        |s| s.messages[4].tool_call_id = Some("unpaired".into()),
        |s| s.messages[4].tool_success = Some(false),
        |s| s.messages[4].content = r#"{"admitted":true}"#.into(),
        |s| s.messages.truncate(3),
        |s| s.add_message(Message::user("actual user instruction")),
        |s| s.add_message(Message::system("new runtime instruction")),
    ];
    for (i, edit) in edits.iter().enumerate() {
        let mut changed = c.clone();
        edit(&mut changed);
        let end = finish(&mut changed, "two");
        assert!(
            end.independent_peer(&changed, &previous, changed.created_at)
                .is_none(),
            "edit {i}"
        );
    }
}
