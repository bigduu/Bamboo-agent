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
    outcome_message(root, actor, key, truncated, "untrusted worker claim")
}

fn outcome_message(
    root: &mut Session,
    actor: &str,
    key: char,
    truncated: bool,
    body: &str,
) -> SessionMessageId {
    let provider = SessionProviderMessage {
        content:SessionMessageContent::text(body),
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

fn natural(text: &str) -> Session {
    let mut s = Session::new("parent", "model");
    s.add_message(Message::user(text));
    s
}

#[test]
fn direct_review_requests_need_no_header_and_two_steps_do_not_invent_a_third() {
    for input in [
        "让两位成员分工，一人实现，另一人独立审查。",
        "请安排两名成员进行独立审核。",
        "Have two agents review independently.",
        "请安排 2 名 Agent 独立审核。",
        "请用两名独立 Agent 做独立复核。",
        "Use two separate workers for an independent code review.",
    ] {
        let mut s = natural(input);
        let initial = Review::current(&s).unwrap().unwrap();
        assert!(initial.hint().contains("[review]"), "{input}");
        assert!(!initial.finished());
        dispatch(&mut s, "review", "inspector", false);
        dispatch(&mut s, "owner", "writer", false);
        admit(&mut s, "writer", 'a');
        assert!(!Review::current(&s).unwrap().unwrap().finished());
        admit(&mut s, "inspector", 'b');
        assert!(Review::current(&s).unwrap().unwrap().finished());
        assert!(blocked(
            &s,
            json!({"target":"writer","message":"[followup] work"})
        ));
        assert!(blocked(&s, json!({"target":"writer","message":"[] work"})));
        s.add_message(Message::user("Start a separate task."));
        assert!(Review::current(&s).is_none());
    }
}

#[test]
fn automatic_followup_binds_only_after_two_different_verified_outcomes() {
    for input in [
        "请让两位成员分工，一人负责库存，另一人独立复核排除清单，后续调整由原成员完成。每人只用 Read，不再委派。",
        "请安排两名成员进行独立审核，追加任务交回原成员。",
        "Use two agents for an independent review. Send the follow-up to the original worker.",
    ] {
        let mut s = natural(input);
        let update = json!({"target":"author","message":"[followup] update"});
        dispatch(&mut s, "owner", "author", false);
        assert!(blocked(&s, update.clone()), "{input}");
        dispatch(&mut s, "review", "critic", false);
        admit(&mut s, "author", 'a');
        admit(&mut s, "critic", 'b');
        assert!(!Review::current(&s).unwrap().unwrap().finished());
        assert!(blocked(&s, json!({"message":"[followup] work"})));
        assert!(!blocked(&s, update));
        dispatch(&mut s, "followup", "author", true);
        let batch = s.messages[s.messages.len()-2].tool_calls.as_ref().unwrap();
        assert_eq!(wait_targets(&s, batch), Some(vec!["author".to_owned()]));
        admit(&mut s, "author", 'c');
        assert!(Review::current(&s).unwrap().unwrap().finished());
    }
}

#[test]
fn examples_negations_unbound_followups_and_machine_messages_do_not_arm_a_review() {
    for input in [
        "请独立审核我的代码。",
        "请安排十二名成员独立审核。",
        "请安排 12 名 Agent 独立审核。",
        "请安排两名成员解释什么是独立审核。",
        "Use two agents to explain what an independent review means.",
        "请安排两名成员，不要进行独立复核。",
        "请安排两名成员并行完成，不用独立审核。",
        "请派出两名成员进行独立审核，追加任务交给另一名同事。",
        "如果让两名成员独立审核会发生什么？",
        "Have two agents do the work without an independent review.",
        "Do not use two agents for an independent review.",
        "Use two agents for an independent review? Explain, please.",
        "Translate: Use two agents for an independent review.",
        "Use two agents for an independent review. Then give a follow-up to someone else.",
        "Use two agents to calculate two sums.",
        "Read this text.\nUse two agents for an independent review.",
    ] {
        assert!(Review::current(&natural(input)).is_none(), "{input}");
    }
    let mut s = natural("Use two agents for an independent review.");
    s.messages[0].metadata = Some(json!({"hidden_from_ui":true}));
    assert!(Review::current(&s).is_none());
    s.messages[0].metadata = Some(json!({"session_message":{"kind":"user_input"}}));
    assert!(Review::current(&s).is_none());
    s.messages[0].metadata = Some(json!({"runtime_kind":"child_completion_resume"}));
    assert!(Review::current(&s).is_none());
}

#[test]
fn parallel_wait_uses_all_and_only_the_two_accepted_calls_in_the_current_batch() {
    let mut s = natural("请并行派出两名独立成员，先派完再等待结果。每人只用 Read。");
    assert!(parallel_read(&s));
    assert!(report_hint(&s).is_some());
    assert!(Review::current(&s).is_none());
    dispatch(&mut s, "one", "alice", false);
    let mut batch = s.messages[1].tool_calls.clone().unwrap();
    assert!(wait_targets(&s, &batch).is_none());
    dispatch(&mut s, "two", "bob", false);
    let mut second = s.messages.remove(3).tool_calls.unwrap().remove(0);
    second.id = "second".into();
    batch.push(second);
    s.messages[1].tool_calls = Some(batch.clone());
    s.messages[3].tool_call_id = Some("second".into());
    assert_eq!(
        wait_targets(&s, &batch),
        Some(vec!["alice".to_owned(), "bob".to_owned()])
    );
    assert!(report_hint(&s).is_none());
    s.messages[3].tool_success = Some(false);
    assert!(wait_targets(&s, &batch).is_none());
    s.messages[3].tool_success = Some(true);
    s.messages[0].content = "请并行派出两名成员，不要等待。".into();
    assert!(wait_targets(&s, &batch).is_none());
    assert!(!parallel_read(&s));
    s.messages[0].content = "并行派出三名成员，每人只用 Read，然后等待结果。".into();
    assert!(!parallel_read(&s));
    assert!(wait_targets(&s, &batch).is_none());
}

#[test]
fn descriptive_or_larger_teams_never_take_the_two_member_shortcut() {
    for text in [
        "请并行派出十二名成员，然后等待结果。",
        "请并行派出12名成员，再等待。",
        "Use two agents in parallel. DO NOT wait for both.",
        "Translate this example: use two agents in parallel and wait for both.",
        "示例：并行安排两名成员，再等待。",
    ] {
        assert!(!intent::parallel_input(text), "{text}");
    }
    assert!(intent::parallel_input(
        "请并行派出 2 名 Agent，再等待结果。"
    ));
}

#[test]
fn builtin_first_turn_is_limited_to_local_reads_without_plugin_dependencies() {
    let input = "请用 SubAgent 并行派出两名成员，再等待。每人只用 Read 查工作区文件。";
    assert!(builtin_read_team(input));
    assert!(builtin_read_team(
        "Use two agents in parallel via SubAgent, use only Read on local files, then wait."
    ));
    for postfix in [
        "请查插件记录。",
        "调用简牍。",
        "Use NOVA",
        "Check memory",
        "with MCP",
        "需要审批",
        "用浏览器",
    ] {
        assert!(
            !builtin_read_team(&format!("{input}{postfix}")),
            "{postfix}"
        );
    }
    assert!(!builtin_read_team(&input.replace("工作区文件", "材料")));
    assert!(!builtin_read_team(&input.replace("只用", "可以用")));
    assert!(!builtin_read_team(&input.replace("两名", "三名")));
    assert!(!builtin_read_team("请告诉我有哪些插件。"));
}

#[test]
fn pair_join_requires_exact_launch_receipts_and_an_implicit_all_wait() {
    use bamboo_domain::{ChildWaitPolicy, WaitingForChildrenState};
    let mut s = natural("请用 SubAgent 并行派出两名成员，再等待。每人只用 Read 查工作区文件。");
    dispatch(&mut s, "owner", "left", false);
    dispatch(&mut s, "review", "right", false);
    let mut wait = WaitingForChildrenState::for_children(
        vec!["right".into(), "left".into()],
        ChildWaitPolicy::All,
        chrono::Utc::now(),
    );
    assert!(join_read_pair(&s, &wait));
    for policy in [ChildWaitPolicy::Any, ChildWaitPolicy::FirstError] {
        wait.wait_for = policy;
        assert!(!join_read_pair(&s, &wait));
    }
    wait.wait_for = ChildWaitPolicy::All;
    wait.registered_by_tool_call_id = Some("call".into());
    assert!(!join_read_pair(&s, &wait));
    wait.registered_by_tool_call_id = None;
    wait.child_session_ids[0] = "other".into();
    assert!(!join_read_pair(&s, &wait));
    wait.child_session_ids[0] = "right".into();
    s.messages.last_mut().unwrap().tool_success = Some(false);
    assert!(!join_read_pair(&s, &wait));
    s.messages.last_mut().unwrap().tool_success = Some(true);
    s.add_message(Message::user("继续处理另一项任务"));
    assert!(!join_read_pair(&s, &wait));
}

#[test]
fn combined_read_check_needs_two_admitted_framed_results_and_no_later_tools() {
    use crate::session_app::child_result_frame::{RESULT_END, RESULT_GUARD};
    let mut s = natural("请并行派出两名独立成员，先派完再等待结果。每人只用 Read。");
    dispatch(&mut s, "one", "alice", false);
    dispatch(&mut s, "two", "bob", false);
    let frame = format!("Runtime notification:{RESULT_GUARD}\n\n{{}}{RESULT_END}");
    let a = outcome_message(&mut s, "bob", '1', false, &frame);
    s.session_inbox_admission_mut().record(a, 1);
    assert!(report_hint(&s).is_none());
    let mut unrelated = s.clone();
    let id = outcome_message(&mut unrelated, "eve", '2', false, &frame);
    unrelated.session_inbox_admission_mut().record(id, 2);
    assert!(report_hint(&unrelated).is_none());
    let b = outcome_message(&mut s, "alice", '2', false, &frame);
    assert!(report_hint(&s).is_none());
    s.session_inbox_admission_mut().record(b, 2);
    assert!(report_hint(&s).unwrap().contains("intent=inspect"));
    dispatch(&mut s, "later", "alice", true);
    assert!(report_hint(&s).is_none());
}

#[test]
fn matching_guidance_is_limited_to_keyed_joins_without_an_active_review() {
    let base = pair_check("Read two local files and compare their sizes");
    assert!(base.contains("intent=inspect"));
    assert!(!base.contains("match records by key"));
    for task in [
        "请按编号匹配并汇总",
        "Join by account ID",
        "MATCH EACH invoice to a customer",
    ] {
        let check = pair_check(task);
        assert!(check.starts_with(base));
        assert!(check.contains("match records by key"));
    }
    let mut task = root().messages[0].content.clone();
    task.push_str(" Join by ID");
    assert_eq!(pair_check(&task), base);
    assert_eq!(
        pair_check("Use two agents for an independent review. Match each row."),
        base
    );
}

#[test]
fn report_replay_requires_the_same_admitted_frame_and_cannot_satisfy_another_step() {
    use crate::session_app::child_result_frame::{RESULT_END, RESULT_GUARD};
    use crate::session_app::child_session::delivery::{frame, Delivery};
    let mut parent = natural(
        "请并行派出两名成员，再等待结果。每人只用 Read，只回复一行 CHECK=文件名.csv:结果，整数。",
    );
    dispatch(&mut parent, "first", "alpha", false);
    dispatch(&mut parent, "second", "beta", false);
    let mut codes = Vec::new();
    for (actor, key) in [("alpha", 'a'), ("beta", 'b')] {
        let mut m=Message::user(format!("Runtime notification: child session `{actor}` finished.{RESULT_GUARD}\n\n{{\"untrusted_text\":\"CHECK={actor}.csv:3\"}}{RESULT_END}"));
        m.metadata = Some(
            json!({"child_session_id":actor,"child_typed_result_included":true,
                                      "child_completion_source_sha256":key.to_string().repeat(64)}),
        );
        frame(&parent, &mut m, false);
        codes.push(m.content.rsplit_once("\nRECEIPT ").unwrap().1.to_owned());
        let id = outcome_message(&mut parent, actor, key, false, &m.content);
        assert!(Delivery::current(&parent).is_none());
        parent.session_inbox_admission_mut().record(id, 1);
    }
    let check = Delivery::current(&parent).unwrap();
    assert!(!check.queried(&parent));
    let mut queried = parent.clone();
    wait_reply(
        &mut queried,
        "alpha",
        json!({"target":"alpha","status":"completed"}),
    );
    assert!(check.queried(&queried));
    queried.messages.last_mut().unwrap().tool_success = Some(false);
    assert!(!check.queried(&queried));
    let mut other = parent.clone();
    wait_reply(
        &mut other,
        "other",
        json!({"target":"other","status":"completed"}),
    );
    assert!(!check.queried(&other));
    let partial = format!("ACK {}", codes[0]);
    let full = format!("ACK {} {}\ncombined", codes[0], codes[1]);
    assert!(check.validate(&partial).is_none());
    assert_eq!(check.validate(&full).unwrap().0, "combined");
    let mut stale = parent.clone();
    stale.messages.last_mut().unwrap().content.pop();
    assert!(check.replay(&stale, &partial).is_none());
    stale = parent.clone();
    stale.add_message(Message::user("another request"));
    assert!(check.replay(&stale, &partial).is_none());
    let replay = check.replay(&parent, &partial).unwrap();
    assert_eq!(replay.len(), 1);
    assert!(replay[0]
        .content
        .ends_with(&parent.messages.last().unwrap().content));
    assert!(admitted_outcome(&parent, &replay[0]).is_none());
    let original_id = parent.messages.last().unwrap().id.clone();
    parent.add_message(replay.into_iter().next().unwrap());
    use crate::session_app::child_session::delivery::superseded;
    assert_eq!(superseded(&parent, &parent.messages), vec![original_id]);
    let mut clipped = parent.messages.clone();
    clipped.last_mut().unwrap().content.pop();
    assert!(superseded(&parent, &clipped).is_empty());
    clipped.pop();
    assert!(superseded(&parent, &clipped).is_empty());
    let next = Delivery::current(&parent).unwrap();
    assert!(next.replay(&parent, &partial).is_none());
    assert!(!next.queried(&queried));
    assert_eq!(next.validate(&full).unwrap().1["redelivered"], true);
}

#[test]
fn only_a_bound_terminal_format_failure_ends_a_pending_review() {
    let mut parent = root();
    dispatch(&mut parent, "build", "author", false);
    dispatch(&mut parent, "lint", "critic", false);
    let id = outcome(&mut parent, "critic", 'c', false);
    let message = parent.messages.pop().unwrap();
    let mut envelope: SessionMessageEnvelope =
        serde_json::from_value(message.metadata.unwrap()["session_message"].clone()).unwrap();
    let SessionMessageBody::ChildOutcome(ref mut outcome) = envelope.body else {
        unreachable!()
    };
    outcome.status = "error".to_owned();
    outcome.error = Some(crate::session_app::child_session::delivery::INVALID_REPORT.to_owned());
    let attrs = &mut outcome.provider_message.as_mut().unwrap().metadata;
    attrs.insert("child_status".into(), json!("error"));
    attrs.insert("child_final_response_included".into(), json!(false));
    parent.add_message(envelope.to_provider_message().unwrap());
    assert!(!Review::current(&parent).unwrap().unwrap().finished());
    parent.session_inbox_admission_mut().record(id, 1);
    assert!(matches!(
        Review::current(&parent),
        Some(Err("team_review: required member failed report validation"))
    ));
    parent.add_message(Message::user("New independent request"));
    assert!(Review::current(&parent).is_none());
}

#[test]
fn a_rejected_report_stops_only_an_admitted_same_request_read_pair() {
    let mut parent = Session::new("root", "model");
    parent.add_message(Message::user("Use two agents in parallel via SubAgent, use only Read on local files, then wait. Reply in one line NOTE=<filename>.log:<result> with one integer."));
    dispatch(&mut parent, "north", "one", false);
    dispatch(&mut parent, "south", "two", false);
    let id = outcome(&mut parent, "one", 'a', false);
    let message = parent.messages.pop().unwrap();
    let mut envelope: SessionMessageEnvelope =
        serde_json::from_value(message.metadata.unwrap()["session_message"].clone()).unwrap();
    let SessionMessageBody::ChildOutcome(ref mut child) = envelope.body else {
        unreachable!()
    };
    child.status = "error".to_owned();
    let attrs = &mut child.provider_message.as_mut().unwrap().metadata;
    attrs.insert("child_status".into(), json!("error"));
    attrs.insert("child_final_response_included".into(), json!(false));
    let mut transient = parent.clone();
    transient.add_message(envelope.to_provider_message().unwrap());
    transient
        .session_inbox_admission_mut()
        .record(id.clone(), 1);
    assert!(Review::current(&transient).is_none());
    let mut plain = parent.clone();
    let mut plain_record = envelope.clone();
    let SessionMessageBody::ChildOutcome(ref mut failure) = plain_record.body else {
        unreachable!()
    };
    failure.error = Some(format!(
        "execution failed: {}",
        super::super::delivery::INVALID_REPORT
    ));
    failure
        .provider_message
        .as_mut()
        .unwrap()
        .metadata
        .remove("child_typed_result_included");
    plain.add_message(plain_record.to_provider_message().unwrap());
    plain.session_inbox_admission_mut().record(id.clone(), 1);
    assert!(matches!(Review::current(&plain), Some(Err(_))));
    let SessionMessageBody::ChildOutcome(ref mut child) = envelope.body else {
        unreachable!()
    };
    child
        .provider_message
        .as_mut()
        .unwrap()
        .metadata
        .insert("child_report_rejected".into(), json!(true));
    parent.add_message(envelope.to_provider_message().unwrap());
    assert!(Review::current(&parent).is_none());
    parent.session_inbox_admission_mut().record(id, 1);
    assert!(matches!(
        Review::current(&parent),
        Some(Err(
            "team_delivery: required member failed report validation"
        ))
    ));
    let mut unrelated = parent.clone();
    unrelated.messages[2].content =
        json!({"actor_id":"other","observed_status":"running_in_background"}).to_string();
    assert!(Review::current(&unrelated).is_none());
    let mut untrusted = transient;
    untrusted
        .messages
        .last_mut()
        .unwrap()
        .metadata
        .as_mut()
        .unwrap()["child_report_rejected"] = json!(true);
    assert!(Review::current(&untrusted).is_none());
    parent.add_message(Message::user("Please summarize my new task"));
    assert!(Review::current(&parent).is_none());
}

#[test]
fn explicit_complete_reads_cannot_be_satisfied_by_wait_or_a_plain_completion() {
    let mut parent = natural("请安排两名成员进行独立审核。用 SubAgent 并行派出两名成员，再等待。每人只用 Read 读取本地文件。只回复一行 DOC=文件名.log:结果，整数。");
    assert!(super::super::delivery::requires_full_read(&parent));
    dispatch(&mut parent, "owner", "author", false);
    dispatch(&mut parent, "review", "critic", false);
    for target in ["author", "critic"] {
        wait_reply(
            &mut parent,
            target,
            json!({"target":target, "status":"completed",
            "message_id":"seen","untrusted_text":"DOC=review.log:12",
            "child_completion_source_sha256": if target == "author" {"a".repeat(64)} else {"b".repeat(64)}}),
        );
    }
    assert!(!Review::current(&parent).unwrap().unwrap().finished());
    admit(&mut parent, "stranger", 'c');
    assert!(!Review::current(&parent).unwrap().unwrap().finished());
    admit(&mut parent, "critic", 'b');
    assert!(matches!(
        Review::current(&parent),
        Some(Err(
            "team_review: required report has no complete validated Read"
        ))
    ));
}

#[test]
fn review_completion_markers_cannot_replace_admitted_frames() {
    let mut parent = natural("请安排两名成员进行独立审核。用 SubAgent 并行派出两名成员，再等待。每人只用 Read 读取本地文件。只回复一行 DOC=文件名.log:结果，整数。");
    dispatch(&mut parent, "owner", "author", false);
    dispatch(&mut parent, "review", "critic", false);
    for (actor, key) in [("author", 'a'), ("critic", 'b')] {
        let id = outcome(&mut parent, actor, key, false);
        let m = parent.messages.pop().unwrap();
        let mut envelope: SessionMessageEnvelope =
            serde_json::from_value(m.metadata.unwrap()["session_message"].clone()).unwrap();
        let SessionMessageBody::ChildOutcome(result) = &mut envelope.body else {
            panic!()
        };
        result
            .provider_message
            .as_mut()
            .unwrap()
            .metadata
            .insert("child_report_validated".into(), json!(true));
        parent.add_message(envelope.to_provider_message().unwrap());
        parent.session_inbox_admission_mut().record(id, 1);
    }
    assert!(matches!(
        Review::current(&parent),
        Some(Err(
            "team_review: incomplete or conflicting delivery receipts"
        ))
    ));
}

#[test]
fn preserve_explicit_range_and_mixed_tool_requests() {
    let request="Use two agents in parallel via SubAgent, use only Read on local files, then wait. Do not read files yourself. Reply in one line NOTE=<filename>.log:<result> with one integer.";
    assert!(super::super::delivery::dispatch_only(&natural(request)));
    assert!(super::super::delivery::dispatch_only(&natural(&format!(
        "{request} Arrange by orange count."
    ))));
    for extra in [
        " offset 50",
        " read lines 1-10",
        " read row 20",
        " limit=3",
        " 取第 2 至 5 行",
        " only the first 10 rows",
        " 使用分页",
        " 取最后三行",
        " Use team_board",
        " use MCP",
    ] {
        let p = natural(&format!("{request}{extra}"));
        assert!(!super::super::delivery::requires_full_read(&p), "{extra}");
        assert!(!super::super::delivery::dispatch_only(&p), "{extra}");
    }
}

#[test]
fn compact_review_only_asks_for_the_missing_assignment_before_waiting() {
    let mut parent = natural("请安排两名成员进行独立审核。用 SubAgent 并行派出两名成员，再等待。每人只用 Read 读取本地文件。只回复一行 DOC=文件名.log:结果，整数。");
    let initial = Review::current(&parent).unwrap().unwrap();
    assert!(initial.supplies_report_hint());
    assert!(initial.hint().contains("[owner]") && initial.hint().contains("[review]"));
    dispatch(&mut parent, "owner", "author", false);
    let live = Review::current(&parent).unwrap().unwrap();
    assert!(live.active_assignment("author", "[owner] assignment", false));
    assert!(!live.active_assignment("critic", "[owner] assignment", false));
    assert!(!live.active_assignment("author", "[review] assignment", false));
    let missing = live.hint();
    assert!(missing.contains("[review]"));
    assert!(!missing.contains("[owner]") && !missing.contains("Wait for target"));
    assert!(!Review::current(&root())
        .unwrap()
        .unwrap()
        .supplies_report_hint());
}

fn notify(
    root: &mut Session,
    actor: &str,
    key: char,
    input: Option<char>,
    failure: Option<&str>,
) -> String {
    use crate::session_app::child_result_frame::{RESULT_END, RESULT_GUARD};
    use crate::session_app::child_session::delivery::frame;
    let mut m = Message::user(format!("Runtime notification: child session `{actor}` finished.{RESULT_GUARD}\n\n{{\"untrusted_text\":\"DOC={actor}.log:3\"}}{RESULT_END}"));
    m.metadata = Some(
        json!({"child_session_id":actor,"child_typed_result_included":true,
        "child_completion_source_sha256":key.to_string().repeat(64)}),
    );
    let token = if failure.is_some() {
        m.content = "Child failed. No answer.".into();
        String::new()
    } else {
        frame(root, &mut m, true);
        m.content.rsplit_once("\nRECEIPT ").unwrap().1.to_owned()
    };
    let id = outcome_message(root, actor, key, false, &m.content);
    let msg = root.messages.pop().unwrap();
    let mut envelope: SessionMessageEnvelope =
        serde_json::from_value(msg.metadata.unwrap()["session_message"].clone()).unwrap();
    let SessionMessageBody::ChildOutcome(outcome) = &mut envelope.body else {
        panic!()
    };
    let meta = &mut outcome.provider_message.as_mut().unwrap().metadata;
    if let Some(input) = input {
        meta.insert(
            "child_followup_sha256".into(),
            json!(input.to_string().repeat(64)),
        );
    }
    if let Some(mode) = failure {
        outcome.status = "error".into();
        meta.insert("child_status".into(), json!("error"));
        meta.insert("child_final_response_included".into(), json!(false));
        if mode != "unsealed" {
            meta.insert(
                "child_failed_source_sha256".into(),
                json!(key.to_string().repeat(64)),
            );
        }
        if mode == "rejected" {
            meta.insert("child_report_rejected".into(), json!(true));
        }
    } else {
        meta.insert("child_report_validated".into(), json!(true));
    }
    root.add_message(envelope.to_provider_message().unwrap());
    if failure != Some("unadmitted") {
        root.session_inbox_admission_mut().record(id, 1);
    }
    token
}

#[test]
fn update_schema_requires_both_validated_outcomes_and_a_pending_owner_action() {
    use super::super::dispatch_schema as dispatch;
    use bamboo_agent_core::tools::{FunctionSchema, ToolSchema};
    let mut s = natural("请安排两名成员进行独立审核，追加任务交回原成员。用 SubAgent 并行派出两名独立成员，先派完再等待结果。每人只用 Read 读取自己的工作区文件。你自己不要读文件。禁止联网、执行命令或修改文件。第一轮，一人只读 a.log 提取数量，另一人只读 b.log 列出异常。给原成员追加任务，让其读取 c.log，给出变动后的数量。只回复一行 DOC=文件名.log:结果，整数。");
    let projected = |session: &Session| {
        let mut schema = ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: "SubAgent".into(),
                description: dispatch::description().into(),
                parameters: dispatch::parameters(),
            },
        };
        assert!(dispatch::project_dispatch(session, &mut schema));
        assert!(dispatch::is_read_projection(&[schema.clone()]));
        schema.function.parameters
    };
    let prompt = |session: &Session| {
        Review::current(session)
            .unwrap()
            .unwrap()
            .dispatch_hint(session)
    };
    let start = prompt(&s);
    assert_eq!(
        projected(&s)["properties"]["message"]["enum"],
        json!(["[owner] a.log 提取数量", "[review] b.log 列出异常"])
    );
    assert!(start.contains("[owner] a.log 提取数量") && start.contains("[review] b.log 列出异常"));
    assert!(!start.contains("c.log"));
    dispatch(&mut s, "owner", "author", false);
    assert!(prompt(&s).contains("[review] b.log 列出异常"));
    dispatch(&mut s, "review", "critic", false);
    notify(&mut s, "author", 'a', None, None);
    assert!(projected(&s)["properties"]["target"]["enum"].is_null());
    notify(&mut s, "critic", 'b', None, None);
    assert_eq!(
        projected(&s)["properties"]["target"]["enum"],
        json!(["author"])
    );
    assert_eq!(projected(&s)["required"], json!(["target", "message"]));
    assert_eq!(
        projected(&s)["properties"]["message"]["enum"],
        json!(["[followup] c.log 给出变动后的数量"])
    );
    assert!(prompt(&s).contains("[followup] c.log 给出变动后的数量"));
    assert!(blocked(
        &s,
        json!({"message":"[followup] c.log 给出变动后的数量"})
    ));
    dispatch(&mut s, "followup", "author", true);
    assert!(projected(&s)["properties"]["target"]["enum"].is_null());
}

#[test]
fn failed_followup_needs_one_queued_retry_of_the_same_input_and_a_fresh_frame() {
    use crate::session_app::child_session::delivery::Delivery;

    fn retry(root: &mut Session, mode: &str) {
        let mut args = json!({"intent":"control","message":"retry","target":"author"});
        let mut result = json!({"actor_id":"author","observed_status":"queued"});
        match mode {
            "no_control" => return,
            "cancel" => args["message"] = json!("cancel"),
            "actor" => args["target"] = json!("critic"),
            "result" => result["actor_id"] = json!("critic"),
            "new_input" => result["delivery_message_id"] = json!("new"),
            "running" => result["observed_status"] = json!("already_running"),
            _ => {}
        }
        root.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "control".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "SubAgent".into(),
                    arguments: args.to_string(),
                },
            }]),
        ));
        let mut reply = Message::tool_result("control", result.to_string());
        reply.metadata = Some(json!({"tool_name":"SubAgent"}));
        reply.tool_success = Some(mode != "failed");
        root.add_message(reply);
    }

    let mut root = natural("请安排两名成员进行独立审核，追加任务交回原成员。用 SubAgent 并行派出两名成员，再等待。每人只用 Read 读取本地文件。只回复一行 DOC=文件名.log:结果，整数。");
    dispatch(&mut root, "owner", "author", false);
    dispatch(&mut root, "review", "critic", false);
    let a = notify(&mut root, "author", 'a', None, None);
    let mut partial = root.clone();
    let partial_review = Review::current(&partial).unwrap().unwrap();
    assert_eq!(partial_review.pending_peer(&partial, None), None);
    partial.messages[0].content.push_str("你自己不要读文件。");
    let partial_review = Review::current(&partial).unwrap().unwrap();
    assert_eq!(partial_review.pending_peer(&partial, None), Some("critic"));
    let mut wait = WaitingForChildrenState::for_children(
        vec!["critic".into()],
        ChildWaitPolicy::All,
        chrono::Utc::now(),
    );
    assert_eq!(
        partial_review.pending_peer(&partial, Some(&wait)),
        Some("critic")
    );
    wait.wait_for = ChildWaitPolicy::Any;
    assert_eq!(partial_review.pending_peer(&partial, Some(&wait)), None);
    wait.wait_for = ChildWaitPolicy::All;
    wait.registered_by_tool_call_id = Some("wait".into());
    assert_eq!(partial_review.pending_peer(&partial, Some(&wait)), None);
    wait.registered_by_tool_call_id = None;
    wait.child_session_ids.push("unrelated".into());
    assert_eq!(partial_review.pending_peer(&partial, Some(&wait)), None);
    partial.messages.last_mut().unwrap().id.push('x');
    assert_eq!(partial_review.pending_peer(&partial, None), None);
    partial.messages.last_mut().unwrap().id.pop();
    partial.add_message(Message::user("Stop and answer now."));
    assert_eq!(partial_review.pending_peer(&partial, None), None);
    let b = notify(&mut root, "critic", 'b', None, None);
    assert!(!Review::current(&root).unwrap().unwrap().finished());
    dispatch(&mut root, "followup", "author", true);
    let pending = Review::current(&root).unwrap().unwrap();
    assert!(pending.active_assignment("author", "[followup] assignment", true));
    assert!(!pending.active_assignment("critic", "[followup] assignment", true));
    assert!(!pending.active_assignment("author", "[followup] assignment", false));
    assert!(!pending.active_assignment("author", "[owner] assignment", false));
    for mode in [
        "exact",
        "actor",
        "result",
        "cancel",
        "failed",
        "running",
        "no_control",
        "duplicate",
        "rejected",
        "new_input",
        "unadmitted",
        "unsealed",
        "stale",
        "wrong_input",
        "wrong_source",
    ] {
        let mut s = root.clone();
        notify(
            &mut s,
            "author",
            if mode == "wrong_source" { 'a' } else { 'e' },
            Some('d'),
            Some(mode),
        );
        if mode == "exact" {
            let hint = Review::current(&s).unwrap().unwrap().hint();
            assert!(hint.contains("message=retry") && hint.contains("target=author"));
            assert!(!hint.contains("Wait for"));
        }
        retry(&mut s, mode);
        if mode == "failed" {
            assert!(Review::current(&s).unwrap().is_err());
        }
        if mode == "exact" {
            assert!(!Review::current(&s)
                .unwrap()
                .unwrap()
                .hint()
                .contains("message=retry"));
            let mut twice = s.clone();
            notify(&mut twice, "author", 'f', Some('d'), Some("exact"));
            assert!(Review::current(&twice).unwrap().is_err());
        }
        if mode == "duplicate" {
            retry(&mut s, mode);
        }
        assert!(Delivery::current(&s).is_none());
        let c = notify(
            &mut s,
            "author",
            if mode == "stale" { 'e' } else { 'c' },
            Some(if mode == "wrong_input" { 'f' } else { 'd' }),
            None,
        );
        if mode == "exact" {
            assert!(Review::current(&s).unwrap().unwrap().finished());
            let check = Delivery::current(&s).unwrap();
            assert!(check.validate(&format!("ACK {a} {b}\nresult")).is_none());
            let (_, proof) = check.validate(&format!("ACK {a} {b} {c}\nresult")).unwrap();
            assert_eq!(proof["confirmed"], 3);
            assert_eq!(proof["notice_ids"].as_array().unwrap().len(), 3);
        } else {
            assert!(Delivery::current(&s).is_none(), "{mode}");
            assert!(
                !matches!(Review::current(&s), Some(Ok(review)) if review.finished()),
                "{mode}"
            );
        }
    }
}

fn pending_read_update(reverse: bool) -> Session {
    let mut parent = natural("请安排两名成员进行独立审核，追加任务交回原成员。用 SubAgent 并行派出两名独立成员，先派完再等待结果。每人只用 Read 查自己负责的工作区文件。你自己不要读文件。一人只读 books.csv 取各项库存，另一人只读 hold.csv 找出 exclude=Y 的项目。收到两人结果之后，再用 SubAgent 指定原 books 成员追加一次任务，让其读取 changes.csv，给出按项加上 change 后的库存。只回复一行 DATA=文件名.csv:结果，整数。");
    let mut pair = [
        ("owner", "alice", 'a', "[owner] books.csv 取各项库存"),
        (
            "review",
            "critic",
            'b',
            "[review] hold.csv 找出 exclude=Y 的项目",
        ),
    ];
    if reverse {
        pair.reverse()
    }
    for (tag, actor, _, message) in pair {
        dispatch(&mut parent, tag, actor, false);
        let i = parent.messages.len() - 2;
        parent.messages[i].tool_calls.as_mut().unwrap()[0]
            .function
            .arguments = json!({"message":message}).to_string();
    }
    for (_, actor, key, _) in pair {
        notify(&mut parent, actor, key, None, None);
    }
    parent
}

fn only_update(parent: &Session) -> Option<ToolCall> {
    use super::super::dispatch_schema;
    use bamboo_agent_core::tools::{FunctionSchema, ToolSchema};
    let mut schema = ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: "SubAgent".into(),
            description: dispatch_schema::description().into(),
            parameters: dispatch_schema::parameters(),
        },
    };
    assert!(dispatch_schema::project_dispatch(parent, &mut schema));
    host_update(parent, &schema)
}

#[test]
fn native_update_binds_only_a_fresh_complete_pair_in_either_order() {
    for reverse in [true, false] {
        let p = pending_read_update(reverse);
        let call = only_update(&p).expect("fresh pair");
        let args: Value = serde_json::from_str(&call.function.arguments).unwrap();
        assert_eq!(
            args,
            json!({"target":"alice","message":"[followup] changes.csv 给出按项加上 change 后的库存"})
        );
        assert!(!blocked(&p, args));
        assert!(blocked(
            &p,
            json!({"message":"[followup] changes.csv 给出按项加上 change 后的库存"})
        ));
        let mut partial = p.clone();
        partial.messages.pop();
        assert!(only_update(&partial).is_none());
        let mut corrupt = p.clone();
        corrupt.messages.last_mut().unwrap().content.push('!');
        assert!(only_update(&corrupt).is_none());
        for change in [
            "请原 hold 成员追加",
            "得到我确认之后指定原 books 成员追加",
            "请原 new 成员追加",
        ] {
            let mut other = p.clone();
            other.messages[0].content = other.messages[0]
                .content
                .replace("指定原 books 成员追加", change);
            assert!(only_update(&other).is_none());
        }
        let mut duplicate = p.clone();
        dispatch(&mut duplicate, "followup", "alice", true);
        assert!(only_update(&duplicate).is_none());
        assert_eq!(review_delivery(&duplicate), Some(ReviewDelivery::Pending));
    }
}

#[test]
fn completed_update_needs_an_ack_for_the_exact_notice_ids() {
    let mut p = pending_read_update(true);
    dispatch(&mut p, "followup", "alice", true);
    notify(&mut p, "alice", 'c', None, None);
    assert_eq!(review_delivery(&p), Some(ReviewDelivery::Ready));
    let ids: Vec<_> = p
        .messages
        .iter()
        .filter(|m| {
            m.metadata
                .as_ref()
                .is_some_and(|v| v["child_report_validated"] == true)
        })
        .map(|m| m.id.clone())
        .collect();
    let mut answer = Message::assistant("Summary", None);
    answer.metadata = Some(json!({"team_delivery":{"confirmed":3,"notice_ids":ids}}));
    p.add_message(answer);
    assert_eq!(review_delivery(&p), Some(ReviewDelivery::Confirmed));
    p.messages.last_mut().unwrap().metadata.as_mut().unwrap()["team_delivery"]["notice_ids"][2] =
        json!(ids[0]);
    assert_eq!(review_delivery(&p), Some(ReviewDelivery::Pending));
}
