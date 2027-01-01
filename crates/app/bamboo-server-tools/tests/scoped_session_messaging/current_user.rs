//! Exercise the same canonical Host tool used by local Session roles.
use super::*;

fn list() -> Value {
    json!({"action":"list_targets","scope":"current_user"})
}

async fn address(f: &Fixture, from: &Session, target: &Session) -> Value {
    let mut request = list();
    request["query"] = json!(target.id);
    let page = result(f.tool().invoke(request, Fixture::ctx(from)).await.unwrap());
    let entry = page["targets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["session_id"] == target.id)
        .expect("discoverable peer");
    assert_eq!(entry["project_id"], json!(target.project_id_meta()));
    assert!(entry.get("workspace").is_none());
    assert!(entry.get("messages").is_none());
    let mut args = send(&target.id, "peer-question", Some("queue_only"));
    args["scope"] = json!("current_user");
    args["peer_ref"] = entry["peer_ref"].clone();
    args
}

#[tokio::test]
async fn children_in_different_projects_can_exchange_threaded_messages_directly() {
    let f = Fixture::new().await;
    let tool = f.tool();
    let mut root = Session::new("other-tree", "model");
    root.set_project_id_meta("project-b");
    let mut child = Session::new_child_of("other-worker", &root, "model", "other");
    child.set_project_id_meta("project-b");
    for session in [&root, &child] {
        f.store.save_session(session).await.unwrap();
    }
    let mut args = address(&f, &f.sender, &child).await;
    args["message"] = json!("build-42");
    args["message_fields"] = json!(1);
    let sender = || Fixture::ctx(&f.sender);
    // The new address book does not silently widen default tree sends.
    assert!(tool
        .invoke(send(&child.id, "out-of-tree", Some("queue_only")), sender())
        .await
        .is_err());
    let first = result(tool.invoke(args.clone(), sender()).await.unwrap());
    let retry = result(tool.invoke(args.clone(), sender()).await.unwrap());
    assert_eq!(first["admitted"], true);
    assert_eq!(first["message_id"], retry["message_id"]);
    assert_eq!(first["inbox_generation"], retry["inbox_generation"]);
    assert_eq!(first["activation"], "not_requested");
    assert!(f.activation.requests.lock().await.is_empty());
    let mut changed = args;
    changed["delivery_intent"] = json!("trigger_turn");
    assert!(tool.invoke(changed, sender()).await.is_err());

    let claims = f.inbox.claim(&child.id, 4).await.unwrap();
    assert_eq!(claims.len(), 1);
    let received = &claims[0].envelope;
    assert_eq!(
        received.source,
        SessionMessageSource::Session {
            session_id: f.sender.id.clone()
        }
    );
    assert_eq!(
        received.kind,
        bamboo_domain::SessionMessageKind::PeerMessage
    );
    assert_eq!(received.id.to_string(), first["message_id"]);
    assert_eq!(
        received.body,
        bamboo_domain::SessionMessageBody::Content(bamboo_domain::SessionMessageContent::text(
            "build-42"
        ))
    );
    let reply = json!({"action":"reply","scope":"current_user","target_session_id":f.sender.id,"reply_to": first["message_id"],
        "operation_id":"peer-answer", "message":"reviewed QA_1", "message_fields":2, "delivery_intent":"trigger_turn"});
    assert!(tool
        .invoke(reply.clone(), Fixture::ctx(&child))
        .await
        .is_err());
    child.add_message(received.to_provider_message().unwrap());
    f.store.save_session(&child).await.unwrap();
    f.inbox.ack(&child.id, &claims[0]).await.unwrap();
    let mut framed = reply.clone();
    framed["message"] = json!("Status: reviewed QA_1");
    assert!(tool.invoke(framed, Fixture::ctx(&child)).await.is_err());
    assert_eq!(f.inbox.inspect(&f.sender.id).await.unwrap().generation, 0);
    assert!(f.activation.requests.lock().await.is_empty());
    let mut forged = reply.clone();
    forged["target_session_id"] = json!(f.recipient.id);
    assert!(tool.invoke(forged, Fixture::ctx(&child)).await.is_err());
    assert!(tool
        .invoke(reply.clone(), Fixture::ctx(&f.recipient))
        .await
        .is_err());
    // Exercise real native permission selection for a received thread.
    use bamboo_agent_core::tools::with_executing_session_caller;
    let config = Arc::new(PermissionConfig::new());
    config.set_enabled(false);
    let executor = OverlayToolExecutor::new(
        Arc::new(bamboo_tools::BuiltinToolExecutor::new_with_permissions(
            Arc::new(ConfigPermissionChecker::new(config.clone())),
        )),
        Arc::new(f.tool()),
    );
    let call = send_call("answer-call", &reply);
    let mut ctx = ToolExecutionContext::none(&call.id);
    ctx.session_id = Some(&child.id);
    let execute = || {
        with_executing_session_caller(
            Some(Arc::new(SessionCallerReference::from(&child))),
            executor.execute_with_context(&call, ctx),
        )
    };
    let answer: Value = serde_json::from_str(&execute().await.unwrap().result).unwrap();
    config.deny_scoped_session_permission(
        &child.id,
        PermissionType::ExecuteCommand,
        "session_message send",
    );
    assert!(execute().await.is_err());
    assert_eq!(answer["activation"], "active_notified");
    assert_eq!(
        *f.activation.requests.lock().await,
        [(f.sender.id.clone(), 1)]
    );
    let replies = f.inbox.claim(&f.sender.id, 4).await.unwrap();
    assert_eq!(replies.len(), 1);
    let answer = &replies[0].envelope;
    assert_eq!(
        answer.source,
        SessionMessageSource::Session {
            session_id: child.id.clone()
        }
    );
    assert_eq!(answer.in_reply_to.as_ref(), Some(&received.id));
    assert_eq!(answer.thread_id, received.thread_id);
    assert_eq!(
        answer.body,
        bamboo_domain::SessionMessageBody::Content(bamboo_domain::SessionMessageContent::text(
            "reviewed QA_1"
        ))
    );
    for parent in [&root, &f.root] {
        assert_eq!(f.inbox.inspect(&parent.id).await.unwrap().generation, 0);
    }
}

#[tokio::test]
async fn cross_project_peer_review_replay_after_ack_does_not_wake_either_member_again() {
    async fn exchange(
        f: &Fixture,
        from: &Session,
        to: &mut Session,
        args: Value,
    ) -> bamboo_domain::SessionMessageEnvelope {
        let tool = f.tool();
        let receipt = result(tool.invoke(args.clone(), Fixture::ctx(from)).await.unwrap());
        assert_eq!(receipt["activation"], "active_notified");
        let claims = f.inbox.claim(&to.id, 2).await.unwrap();
        assert_eq!(claims.len(), 1);
        let incoming = &claims[0].envelope;
        assert_eq!(receipt["message_id"], incoming.id.to_string());
        assert_eq!(
            incoming.source,
            SessionMessageSource::Session {
                session_id: from.id.clone()
            }
        );
        assert_eq!(
            incoming.body,
            bamboo_domain::SessionMessageBody::Content(bamboo_domain::SessionMessageContent::text(
                args["message"].as_str().unwrap()
            ))
        );
        to.add_message(incoming.to_provider_message().unwrap());
        f.store.save_session(to).await.unwrap();
        f.inbox.ack(&to.id, &claims[0]).await.unwrap();
        let replay = result(tool.invoke(args, Fixture::ctx(from)).await.unwrap());
        assert_eq!(replay["message_id"], receipt["message_id"]);
        assert_eq!(replay["inbox_generation"], receipt["inbox_generation"]);
        assert!(f.inbox.claim(&to.id, 2).await.unwrap().is_empty());
        incoming.clone()
    }

    let f = Fixture::new().await;
    let mut requester = f.sender.clone();
    let mut owner = Session::new("review-owner", "model");
    owner.set_project_id_meta("project-b");
    let mut reviewer = Session::new_child_of("reviewer", &owner, "model", "review");
    reviewer.set_project_id_meta("project-b");
    for session in [&owner, &reviewer] {
        f.store.save_session(session).await.unwrap();
    }
    let mut ask = address(&f, &requester, &reviewer).await;
    ask["message"] = json!("Can you verify the documented retry behavior?");
    ask["delivery_intent"] = json!("trigger_turn");
    let mut plan = Fixture::ctx(&requester);
    plan.plan_read_only = true;
    assert!(f.tool().invoke(ask.clone(), plan).await.is_err());
    let mut stale = ask.clone();
    stale["peer_ref"] = json!("wrong-address");
    assert!(f
        .tool()
        .invoke(stale, Fixture::ctx(&requester))
        .await
        .is_err());
    assert_eq!(f.inbox.inspect(&reviewer.id).await.unwrap().generation, 0);
    assert!(f.activation.requests.lock().await.is_empty());

    let question = exchange(&f, &requester, &mut reviewer, ask).await;
    let reply = json!({
        "scope":"current_user", "action":"reply", "target_session_id":requester.id,
        "operation_id":"review-result", "reply_to":question.id,
        "message":"The guide calls for an identical retry.", "delivery_intent":"trigger_turn"
    });
    let answer = exchange(&f, &reviewer, &mut requester, reply).await;
    assert_eq!(answer.in_reply_to.as_ref(), Some(&question.id));
    assert_eq!(answer.thread_id, question.thread_id);
    assert_eq!(
        *f.activation.requests.lock().await,
        [(reviewer.id.clone(), 1), (requester.id.clone(), 1)]
    );
    for parent in [&owner, &f.root] {
        assert_eq!(f.inbox.inspect(&parent.id).await.unwrap().generation, 0);
    }
}

#[tokio::test]
async fn current_user_message_fields_reject_before_delivery_and_allow_correction() {
    let f = Fixture::new().await;
    let tool = f.tool();
    let sender = || Fixture::ctx(&f.sender);
    let mut args = address(&f, &f.sender, &f.recipient).await;
    args["delivery_intent"] = json!("trigger_turn");
    args["message"] = json!("Build_42");
    let schema = tool.parameters_schema();
    let field = &schema["properties"]["message_fields"];
    assert_eq!(field["type"], "integer");
    assert_eq!(field["minimum"], 1);
    assert_eq!(field["maximum"], 16);
    for count in [
        json!(null),
        json!(true),
        json!("1"),
        json!(1.5),
        json!(-1),
        json!(0),
        json!(17),
    ] {
        args["message_fields"] = count;
        assert!(tool.invoke(args.clone(), sender()).await.is_err());
    }
    args["message_fields"] = json!(1);
    for text in [
        "",
        "Build_42 ",
        " Build_42",
        "ask Build_42",
        "[Build_42]",
        "编号Build_42",
        "Build_42\n",
        "Build_42\0",
    ] {
        let mut invalid = args.clone();
        invalid["message"] = json!(text);
        let err = tool
            .invoke(invalid, sender())
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("message_fields=1") && !err.contains("Build_42"));
    }
    let mut stale = args.clone();
    stale["peer_ref"] = json!("stale");
    assert!(tool.invoke(stale, sender()).await.is_err());
    let mut plan = sender();
    plan.plan_read_only = true;
    assert!(tool.invoke(args.clone(), plan).await.is_err());
    let mut legacy = send(&f.recipient.id, "legacy", Some("queue_only"));
    legacy["message_fields"] = json!(3);
    assert!(tool.invoke(legacy, sender()).await.is_err());
    let mut lookup = list();
    lookup["message_fields"] = json!(1);
    assert!(tool.invoke(lookup, sender()).await.is_err());
    assert_eq!(
        f.inbox.inspect(&f.recipient.id).await.unwrap().generation,
        0
    );
    assert!(f.activation.requests.lock().await.is_empty());

    let first = result(tool.invoke(args.clone(), sender()).await.unwrap());
    assert_eq!(first["admitted"], true);
    let mut uncounted = args.clone();
    uncounted.as_object_mut().unwrap().remove("message_fields");
    let replay = result(tool.invoke(uncounted, sender()).await.unwrap());
    assert_eq!(replay["message_id"], first["message_id"]);
    assert_eq!(replay["inbox_generation"], first["inbox_generation"]);
    args["message"] = json!("Build_43");
    assert!(tool.invoke(args, sender()).await.is_err());
    assert_eq!(
        f.inbox.inspect(&f.recipient.id).await.unwrap().generation,
        1
    );
}

#[tokio::test]
async fn current_user_recovery_keeps_the_reply_route_and_does_not_echo_contents() {
    let f = Fixture::new().await;
    let tool = f.tool();
    for action in ["send", "reply"] {
        for intent in [None, Some(json!("wrong")), Some(Value::Null)] {
            let mut args = address(&f, &f.sender, &f.recipient).await;
            args["message"] = json!("sensitive-payload");
            args.as_object_mut().unwrap().remove("delivery_intent");
            if action == "reply" {
                args["action"] = json!("reply");
                args["reply_to"] = json!("received-id");
                args.as_object_mut().unwrap().remove("peer_ref");
            }
            if let Some(value) = intent {
                args["delivery_intent"] = value;
            }
            let err = tool
                .invoke(args, Fixture::ctx(&f.sender))
                .await
                .unwrap_err()
                .to_string();
            for required in [
                "scope=current_user",
                "delivery_intent",
                "trigger_turn",
                "queue_only",
                "no idle wake",
            ] {
                assert!(err.contains(required), "{required}");
            }
            assert_eq!(err.contains("reply_to=message_id"), action == "reply");
            assert!(!err.contains("sensitive-payload") && !err.contains("received-id"));
        }
    }
    assert_eq!(
        f.inbox.inspect(&f.recipient.id).await.unwrap().generation,
        0
    );
    assert!(f.activation.requests.lock().await.is_empty());
}

#[tokio::test]
async fn current_user_unstructured_message_keeps_the_requested_separators() {
    let f = Fixture::new().await;
    let mut args = address(&f, &f.sender, &f.recipient).await;
    args["delivery_intent"] = json!("queue_only");
    args["message"] = json!("v1.2, #42");
    let first = result(
        f.tool()
            .invoke(args, Fixture::ctx(&f.sender))
            .await
            .unwrap(),
    );
    assert_eq!(first["admitted"], true);
    let claims = f.inbox.claim(&f.recipient.id, 4).await.unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(
        claims[0].envelope.body,
        bamboo_domain::SessionMessageBody::Content(bamboo_domain::SessionMessageContent::text(
            "v1.2, #42"
        ))
    );
}

#[tokio::test]
async fn current_user_namespace_requires_canonical_host_original_caller_and_explicit_intent() {
    let f = Fixture::new().await;
    let tool = f.tool();
    let ctx = || Fixture::ctx(&f.root);
    let target = f.new_root("second-root").await;
    let args = address(&f, &f.root, &target).await;
    let bare = SessionMessageTool::new(f.messenger.clone());
    assert!(bare.parameters_schema()["properties"]
        .get("message_fields")
        .is_none());
    assert!(bare.parameters_schema()["properties"]
        .get("scope")
        .is_none());
    assert_eq!(
        tool.parameters_schema()["properties"]["scope"]["enum"],
        json!(["current_user"])
    );
    for request in [list(), args.clone()] {
        assert!(bare.invoke(request.clone(), ctx()).await.is_err());
        let mut missing = ctx();
        missing.executing_caller = None;
        assert!(tool.invoke(request.clone(), missing).await.is_err());
        let stale = Session::new(f.root.id.clone(), "model");
        assert!(tool.invoke(request, Fixture::ctx(&stale)).await.is_err());
    }
    let mut readonly = ctx();
    readonly.plan_read_only = true;
    assert!(tool.invoke(args.clone(), readonly).await.is_err());
    for key in ["scope", "delivery_intent", "peer_ref"] {
        let mut incomplete = args.clone();
        incomplete.as_object_mut().unwrap().remove(key);
        assert!(tool.invoke(incomplete, ctx()).await.is_err());
    }
    for (key, value) in [
        ("peer_ref", json!("stale")),
        ("target_ref", json!(null)),
        ("action", json!("steer")),
        ("delivery_intent", json!(null)),
        ("target_session_id", json!(f.sender.id)),
        ("scope", json!(null)),
        ("scope", json!("other_user")),
    ] {
        let mut forged = args.clone();
        forged[key] = value;
        assert!(tool.invoke(forged, ctx()).await.is_err());
    }
    for (key, value) in [
        ("limit", json!(0)),
        ("limit", json!(21)),
        ("query", json!("界".repeat(86))),
        ("cursor", json!("../other")),
        ("project_id", json!("project-b")),
    ] {
        let mut invalid = list();
        invalid[key] = value;
        assert!(tool.invoke(invalid, ctx()).await.is_err());
    }
    assert_eq!(f.inbox.inspect(&target.id).await.unwrap().generation, 0);
    assert_eq!(f.inbox.inspect(&f.sender.id).await.unwrap().generation, 0);
}

#[tokio::test]
async fn supervisor_can_exchange_peer_messages_without_management_or_followup_authority() {
    let f = Fixture::new().await;
    let supervisor = f.supervisor(&[]).await;
    for (sender, recipient) in [(&supervisor, &f.sender), (&f.sender, &supervisor)] {
        let args = address(&f, sender, recipient).await;
        let receipt = result(f.tool().invoke(args, Fixture::ctx(sender)).await.unwrap());
        assert_eq!(receipt["activation"], "not_requested");
        let claims = f.inbox.claim(&recipient.id, 5).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(
            claims[0].envelope.kind,
            bamboo_domain::SessionMessageKind::PeerMessage
        );
        assert_eq!(
            claims[0].envelope.source,
            SessionMessageSource::Session {
                session_id: sender.id.clone()
            }
        );
    }
}
