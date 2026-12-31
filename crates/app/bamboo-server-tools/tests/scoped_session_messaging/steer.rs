//! Steer shares a provider schema with send but never its routing permissions.

use super::*;
use bamboo_engine::SessionActivationRouter;
use bamboo_llm::providers::common::openai_responses::loaded_tool_to_responses_json;

fn steer(target: &str) -> Value {
    json!({"action":"steer","target_session_id":target,"expected_run_id":"private-run",
           "operation_id":"private-op","message":"private message"})
}

fn routed_tool(f: &Fixture, router: &Arc<SessionActivationRouter>) -> SessionMessageTool {
    let messenger = Arc::new(SessionMessenger::new(
        f.store.clone(),
        f.inbox.clone(),
        router.clone(),
    ));
    SessionMessageTool::new(messenger.clone()).with_scoped_sender(Arc::new(
        CanonicalSessionSendAdapter::new(f.store.clone(), messenger),
    ))
}

#[tokio::test]
async fn supervisor_send_reference_cannot_authorize_steer() {
    let f = Fixture::new().await;
    let target = f.new_root("private-target").await;
    let supervisor = f.supervisor(&[&target.id]).await;
    let router = SessionActivationRouter::new();
    let tool = routed_tool(&f, &router);
    let registration = router
        .register_session_run(&target, "private-run")
        .await
        .unwrap();
    let mut input = steer(&target.id);
    input["target_ref"] =
        f.supervisor_send_args(&supervisor, &target.id, "s1").await["target_ref"].clone();
    let before = f.inbox.inspect(&target.id).await.unwrap();
    let malformed = tool
        .invoke(input.clone(), Fixture::ctx(&supervisor))
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(
        f.inbox.inspect(&target.id).await.unwrap().generation,
        before.generation
    );
    input.as_object_mut().unwrap().remove("target_ref");
    let denied = tool
        .invoke(input, Fixture::ctx(&supervisor))
        .await
        .unwrap_err()
        .to_string();
    let absent = tool
        .invoke(steer("private-missing"), Fixture::ctx(&supervisor))
        .await
        .unwrap_err()
        .to_string();
    let after = f.inbox.inspect(&target.id).await.unwrap();
    registration.finish(0).await.unwrap();
    assert_eq!(before.generation, after.generation);
    assert_eq!(before.pending, after.pending);
    assert_eq!(denied, "Execution failed: peer target is unavailable");
    assert_eq!(absent, denied);
    assert!(
        malformed.contains("steer does not accept target_ref") && malformed.contains("same-tree"),
        "{malformed}"
    );
    assert!(!malformed.contains("private") && !malformed.contains(&supervisor.id));
}

#[tokio::test]
async fn steer_fields_survive_provider_projection() {
    let f = Fixture::new().await;
    for tool in [f.tool(), SessionMessageTool::new(f.messenger.clone())] {
        let projected = loaded_tool_to_responses_json(&tool.to_schema());
        for schema in [&tool.parameters_schema(), &projected["parameters"]] {
            let validator = jsonschema::validator_for(schema).unwrap();
            assert!(validator.is_valid(&steer(&f.recipient.id)));
            let props = &schema["properties"];
            let action = props["action"]["description"].as_str().unwrap_or_default();
            assert!(
                action.contains("steer") && action.contains("only"),
                "{action}"
            );
            for field in [
                "target_session_id",
                "expected_run_id",
                "operation_id",
                "message",
            ] {
                assert!(action.contains(field), "{action}");
            }
            let reference = props["target_ref"]["description"].as_str().unwrap();
            assert!(
                reference.contains("send") && reference.contains("never steer"),
                "{reference}"
            );
        }
    }
}

#[tokio::test]
async fn hints_are_bounded_and_corrected_same_tree_retry_admits_once() {
    let f = Fixture::new().await;
    let router = SessionActivationRouter::new();
    let tool = routed_tool(&f, &router);
    let registration = router
        .register_session_run(&f.recipient, "private-run")
        .await
        .unwrap();
    let args = steer(&f.recipient.id);
    let mut missing = args.clone();
    missing.as_object_mut().unwrap().remove("expected_run_id");
    let extra = |field: &str, value: &str| {
        let mut input = args.clone();
        input[field] = json!(value);
        input
    };
    let generic = "invalid session_message arguments";
    for (input, hint) in [
        (missing, "steer requires expected_run_id"),
        (
            extra("delivery_intent", "trigger_turn"),
            "steer does not accept delivery_intent",
        ),
        (
            extra("scope", "current_user"),
            "steer does not accept scope",
        ),
        (
            extra("action", "send"),
            "send does not accept expected_run_id",
        ),
        (extra("private-key", "private-value"), generic),
        (extra("action", "private-action"), generic),
        (
            extra("reply_to", &"private-value".repeat(500)),
            "steer does not accept reply_to",
        ),
    ] {
        let error = tool
            .invoke(input, Fixture::ctx(&f.sender))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with(&format!("Invalid arguments: {hint}")),
            "{error}"
        );
        assert!(
            error.len() < 256 && !error.contains("private") && !error.contains(&f.recipient.id)
        );
        assert_eq!(
            f.inbox.inspect(&f.recipient.id).await.unwrap().generation,
            0
        );
    }
    let first = result(
        tool.invoke(args.clone(), Fixture::ctx(&f.sender))
            .await
            .unwrap(),
    );
    assert_eq!(first["accepted"], true);
    let before = f.inbox.inspect(&f.recipient.id).await.unwrap();
    let replay = result(tool.invoke(args, Fixture::ctx(&f.sender)).await.unwrap());
    assert_eq!(replay["replayed"], true);
    assert_eq!(first["message_id"], replay["message_id"]);
    assert_eq!(
        f.inbox.inspect(&f.recipient.id).await.unwrap().generation,
        before.generation
    );
    registration.finish(0).await.unwrap();
}
