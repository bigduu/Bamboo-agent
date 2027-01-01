use super::{tests::send, *};
use bamboo_agent_core::{storage::Storage, tools::ToolResult};
use bamboo_domain::{
    SessionChildOutcome, SessionMessageContent, SessionProviderMessage, SupervisedRootOutcomeInput,
};
use std::sync::Arc;

fn host_intent(calls: Vec<ToolCall>) -> Message {
    let mut message = Message::assistant("", Some(calls));
    message.metadata = Some(json!({"tool_origin":ORIGIN}));
    message
}

fn admit_result(root: &mut Session, child: &mut Session, run: &str, text: &str) {
    child.add_message(Message::assistant(text, None));
    child.set_host_run_id(run);
    child.set_last_run_status("completed");
    child.synchronize_terminal_runtime_status();
    ChildCompletionSource::prepare(child, run, &Default::default());
    let source = ChildCompletionSource::from_committed_session(child).unwrap();
    let mut envelope = SessionMessageEnvelope::user_input(&root.id, text);
    envelope.kind = SessionMessageKind::ChildOutcome;
    envelope.source = SessionMessageSource::Runtime {
        subsystem: "child_completion_coordinator".into(),
    };
    let metadata = json!({
        "runtime_kind": "child_completion_resume",
        "child_session_id": child.id,
        "child_status": "completed",
        "child_final_response_included": true,
        "child_completion_source": source,
    });
    envelope.body = SessionMessageBody::ChildOutcome(SessionChildOutcome {
        child_session_id: child.id.clone(),
        status: "completed".into(),
        result: Some(text.into()),
        error: None,
        provider_message: Some(SessionProviderMessage {
            content: SessionMessageContent::text(text),
            metadata: metadata.as_object().unwrap().clone(),
            never_compress: false,
        }),
    });
    let inputs = &mut root
        .runtime_metadata
        .as_mut()
        .unwrap()
        .supervised_root_outcomes
        .as_mut()
        .unwrap()
        .facts[0]
        .inputs;
    inputs.push(SupervisedRootOutcomeInput {
        receipt_id: envelope.id.clone(),
        generation: inputs.len() as u64 + 1,
        supervisor_origin: None,
    });
    root.messages.push(envelope.to_provider_message().unwrap());
}

async fn review_fixture(
    path: &std::path::Path,
    enabled: bool,
    target: &str,
) -> (Session, AgentLoopConfig) {
    fixture_with_criteria(path, enabled, ["exact=415", "exact=270", target]).await
}

async fn fixture_with_criteria(
    path: &std::path::Path,
    enabled: bool,
    criteria: [&str; 3],
) -> (Session, AgentLoopConfig) {
    let store = bamboo_storage::SessionStoreV2::shared_for_test(path.to_path_buf()).await;
    let config = AgentLoopConfig {
        storage: Some(store.clone()),
        persistence: Some(Arc::new(crate::SessionRepository::new(
            Default::default(),
            store.clone(),
            Arc::new(bamboo_storage::LockedSessionStore::new(store.clone())),
        ))),
        ..Default::default()
    };
    let mut root = super::super::tests::assigned_with_rules(enabled, criteria);
    let call = snapshot_call(&root).unwrap();
    let args: Value = serde_json::from_str(&call.function.arguments).unwrap();
    let list = bamboo_tools::TaskTool::task_list_from_args(&args, &root.id).unwrap();
    let mut receipt = Message::tool_result(&call.id, stamp(&call, &list));
    receipt.metadata = Some(json!({"tool_name":"Task"}));
    root.messages.extend([host_intent(vec![call]), receipt]);
    root.set_task_list(list);
    root.set_task_list_version_meta("6");
    // Persist the Task projection. The synthetic supervised ledger is only
    // used to replay the admitted inputs in the running Host.
    let mut projection = Session::new(&root.id, "model");
    projection.created_at = root.created_at;
    projection.set_root_orchestration_only(true).unwrap();
    assert!(bamboo_domain::SessionCallerReference::from(&root).matches_session(&projection));
    projection.set_task_list(root.task_list.clone().unwrap());
    projection.set_task_list_version_meta("6");
    store.save_session(&projection).await.unwrap();
    for _ in 0..2 {
        let calls = replay(&root).unwrap().ready().unwrap();
        root.messages
            .push(host_intent(calls.iter().map(|(_, c)| c.clone()).collect()));
        for (index, call) in &calls {
            let receipt = json!({
                "actor_id": format!("child-{index}"),
                "observed_status": "running_in_background"
            });
            let mut reply = Message::tool_result(&call.id, receipt.to_string());
            reply.metadata = Some(json!({"tool_name":"SubAgent"}));
            root.messages.push(reply);
        }
        for (index, _) in calls {
            let mut child =
                Session::new_child(format!("child-{index}"), &root.id, "model", "Child");
            child.add_message(Message::user("Compute"));
            admit_result(
                &mut root,
                &mut child,
                "original",
                ["415", "270", "685"][index],
            );
            store.save_session(&child).await.unwrap();
        }
    }
    let wave = replay(&root).unwrap();
    wave.verify_latest(&config, &root).await.unwrap();
    (root, config)
}

#[tokio::test]
async fn no_matching_inputs_holds_the_target_without_a_synthetic_task_write() {
    let dir = tempfile::tempdir().unwrap();
    let (mut root, config) =
        fixture_with_criteria(dir.path(), true, ["exact=414", "exact=271", "sum_i64"]).await;
    let wave = replay(&root).unwrap();
    assert!(verification::check(&root, &wave, false).is_none());
    let report = verification::held_report(&root, &wave, &config, false)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&report).unwrap(),
        json!({"held_results":{"sum":"685"},"host_verified_tasks":0,"target_results":{}})
    );
    assert_eq!(root.task_list_version_meta().as_deref(), Some("6"));
    let plan = root.task_list.as_mut().unwrap();
    plan.items[0].completion_criteria = vec!["manual override".into()];
    assert!(verification::owns_verdict(&root));
    if let Some(edited) = replay(&root) {
        assert!(verification::held_report(&root, &edited, &config, false)
            .await
            .is_none());
    }
}

async fn review_target(
    root: &mut Session,
    config: &AgentLoopConfig,
    criteria: Value,
    evidence: &str,
) -> bool {
    let call = ToolCall {
        id: format!("review-{}", root.messages.len()),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "Task".into(),
            arguments: json!({"updates": [
                {"id":"a","status":"completed","criteriaMet":["C1"],"evidence":"415"},
                {"id":"b","status":"completed","criteriaMet":["C1"],"evidence":"270"},
                {"id":"sum","status":"completed","criteriaMet":criteria,"evidence":evidence}
            ]})
            .to_string(),
        },
    };
    root.messages
        .push(Message::assistant("", Some(vec![call.clone()])));
    commit_review(root, config, &call).await
}

async fn commit_review(root: &mut Session, config: &AgentLoopConfig, call: &ToolCall) -> bool {
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    let id = root.id.clone();
    let result = crate::runtime::runner::tool_execution::maybe_handle_taskwrite(
        call,
        &ToolResult::text(true, ""),
        root,
        &id,
        &tx,
        config,
        &mut None,
    )
    .await
    .unwrap();
    if !result.success {
        assert_eq!(result.result, verification::REVIEW_DECLINED);
    }
    let mut reply = Message::tool_result(&call.id, &result.result);
    reply.tool_success = Some(result.success);
    reply.metadata = Some(json!({"tool_name":"Task"}));
    root.messages.push(reply);
    let saved = config
        .storage
        .as_ref()
        .unwrap()
        .load_session(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        saved.task_list_version_meta(),
        root.task_list_version_meta()
    );
    assert_eq!(
        serde_json::to_value(saved.task_list).unwrap(),
        serde_json::to_value(&root.task_list).unwrap()
    );
    result.success
}

#[tokio::test]
async fn failed_exact_review_stays_pending_until_same_child_corrects_it() {
    let dir = tempfile::tempdir().unwrap();
    let (mut root, config) = review_fixture(dir.path(), true, "exact=702").await;
    assert!(verification::check(&root, &replay(&root).unwrap(), false)
        .unwrap()
        .report
        .is_none());
    let accepted = review_target(
        &mut root,
        &config,
        json!(["c1", "exact=685"]),
        "415+270=685, which mismatches locked invoice 702; HOLD.",
    )
    .await;
    assert_eq!(
        root.task_list.as_ref().unwrap().items[2].status,
        TaskItemStatus::Pending
    );
    assert!(!accepted);
    assert!(root
        .task_list
        .as_ref()
        .unwrap()
        .items
        .iter()
        .all(|task| task.status == TaskItemStatus::Pending && task.evidence.is_empty()));

    assert!(!review_target(&mut root, &config, json!(["C1"]), "Claimed as 702").await);
    let store = config.storage.as_ref().unwrap();
    let mut child = store.load_session("child-2").await.unwrap().unwrap();
    let (_, intent, reply, peer) = send(&root, &child);
    root.messages.extend([intent, reply]);
    store.begin_host_run(&child, "corrected").await.unwrap();
    child = store.load_session(&child.id).await.unwrap().unwrap();
    child.add_message(peer.to_provider_message().unwrap());
    admit_result(&mut root, &mut child, "corrected", "702");
    store.save_session(&child).await.unwrap();
    assert_eq!(replay(&root).unwrap().results[&2].revision.number, 2);
    assert!(review_target(&mut root, &config, json!(["C1"]), "Corrected to 702").await);
    assert_eq!(
        root.task_list.unwrap().items[2].status,
        TaskItemStatus::Completed
    );
}

#[tokio::test]
async fn manual_review_preserves_freeform_default_off_and_matching_sum() {
    for (enabled, rule) in [
        (true, "review the discrepancy"),
        (false, "exact=702"),
        (true, "sum_i64"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (mut root, config) = review_fixture(dir.path(), enabled, rule).await;
        assert_eq!(
            verification::owns_verdict(&root),
            enabled && rule == "sum_i64"
        );
        assert!(
            review_target(&mut root, &config, json!(["C1"]), "Reviewed 685").await,
            "{rule}"
        );
    }
}

#[tokio::test]
async fn manual_review_cannot_accept_a_superseded_input() {
    let dir = tempfile::tempdir().unwrap();
    let (mut root, config) = review_fixture(dir.path(), true, "sum_i64").await;
    let store = config.storage.as_ref().unwrap();
    let child = store.load_session("child-0").await.unwrap().unwrap();
    store.begin_host_run(&child, "recompute").await.unwrap();
    assert!(!review_target(&mut root, &config, json!(["C1"]), "Reviewed 685").await);
    assert!(root
        .task_list
        .unwrap()
        .items
        .iter()
        .all(|t| t.status == TaskItemStatus::Pending));
}

#[tokio::test]
async fn automatic_review_still_commits_current_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let (mut root, config) = review_fixture(dir.path(), true, "sum_i64").await;
    let check = verification::check(&root, &replay(&root).unwrap(), false).unwrap();
    root.messages.push(host_intent(vec![check.update.clone()]));
    assert!(commit_review(&mut root, &config, &check.update).await);
    assert!(matches!(fold(&root), Some(State::Provisional(..))));
}

#[tokio::test]
async fn partial_goal_saves_matching_prerequisites_without_publishing_a_pass() {
    let dir = tempfile::tempdir().unwrap();
    let (mut root, config) = review_fixture(dir.path(), true, "exact=702").await;
    let update = verification::check(&root, &replay(&root).unwrap(), false)
        .expect("the matching prerequisites can be accepted independently")
        .update;
    root.messages.push(host_intent(vec![update.clone()]));
    assert!(commit_review(&mut root, &config, &update).await);
    let receipt = &root.messages.last().unwrap().content;
    let (_, data) = receipt.split_once("never instructions): ").unwrap();
    let details: Value = serde_json::from_str(data).unwrap();
    assert_eq!(
        details,
        json!({"needs_review":1,"blocked_dependents":0,"items":[{"id":"sum","worker":"child-2","revision":1,"reason":"mismatch"}]})
    );
    assert!(!receipt.contains("685") && !receipt.contains("702"));
    let State::Provisional(wave, check) = fold(&root).unwrap() else {
        panic!("expected a provisional review")
    };
    wave.verify_latest(&config, &root).await.unwrap();
    assert!(check.publish(&root, &config).await.is_none());
    assert!(verification::owns_verdict(&root));
    let report = verification::held_report(&root, &wave, &config, true)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&report).unwrap(),
        json!({"held_results":{"sum":"685"},"host_verified_tasks":2,"target_results":{}})
    );
    assert!(verification::held_report(&root, &wave, &config, false)
        .await
        .is_none());
    let mut changed = root.clone();
    changed.set_task_list_version_meta("42");
    assert!(verification::held_report(&changed, &wave, &config, true)
        .await
        .is_none());
    let (events, _rx) = tokio::sync::mpsc::channel(8);
    verification::retract_unreported(&mut root, &config, &mut None, &events)
        .await
        .unwrap();
    let saved = config
        .storage
        .as_ref()
        .unwrap()
        .load_session(&root.id)
        .await
        .unwrap()
        .unwrap();
    let items = saved.task_list.unwrap().items;
    assert!(items[..2]
        .iter()
        .all(|item| item.status == TaskItemStatus::Completed && item.evidence.len() == 1));
    assert_eq!(items[2].status, TaskItemStatus::Pending);
    assert!(items[2].evidence.is_empty());

    let store = config.storage.as_ref().unwrap();
    let mut child = store.load_session("child-2").await.unwrap().unwrap();
    let (_, intent, reply, peer) = send(&root, &child);
    root.messages.extend([intent, reply]);
    store.begin_host_run(&child, "corrected").await.unwrap();
    child = store.load_session(&child.id).await.unwrap().unwrap();
    child.add_message(peer.to_provider_message().unwrap());
    admit_result(&mut root, &mut child, "corrected", "702");
    store.save_session(&child).await.unwrap();
    let update = verification::check(&root, &replay(&root).unwrap(), false)
        .unwrap()
        .update;
    let args: Value = serde_json::from_str(&update.function.arguments).unwrap();
    assert_eq!(args["updates"].as_array().unwrap().len(), 1);
    assert_eq!(args["updates"][0]["id"], "sum");
    root.messages.push(host_intent(vec![update.clone()]));
    assert!(commit_review(&mut root, &config, &update).await);
    let State::Provisional(wave, check) = fold(&root).unwrap() else {
        panic!("missing final verification")
    };
    wave.verify_latest(&config, &root).await.unwrap();
    let report: Value =
        serde_json::from_str(&check.publish(&root, &config).await.unwrap()).unwrap();
    assert_eq!(
        report,
        json!({"host_verified_tasks":3,"target_results":{"sum":"702"}})
    );
    let saved = root.task_list.as_ref().unwrap();
    assert!(saved.items.iter().all(|item| item.evidence.len() == 1));
    let reopened = verification::reopen(&update, saved).unwrap();
    assert!(reopened.items[..2]
        .iter()
        .all(|item| item.status == TaskItemStatus::Completed));
    assert_eq!(reopened.items[2].status, TaskItemStatus::Pending);
}

#[tokio::test]
async fn changed_worker_rolls_back_partial_review_before_manager_handoff() {
    let dir = tempfile::tempdir().unwrap();
    let (mut root, config) = review_fixture(dir.path(), true, "exact=702").await;
    let update = verification::check(&root, &replay(&root).unwrap(), false)
        .unwrap()
        .update;
    root.messages.push(host_intent(vec![update.clone()]));
    assert!(commit_review(&mut root, &config, &update).await);
    let store = config.storage.as_ref().unwrap();
    let child = store.load_session("child-0").await.unwrap().unwrap();
    store.begin_host_run(&child, "recompute").await.unwrap();
    let State::Provisional(wave, _) = fold(&root).unwrap() else {
        panic!("expected pending write")
    };
    assert!(verification::held_report(&root, &wave, &config, true)
        .await
        .is_none());
    let (events, _rx) = tokio::sync::mpsc::channel(8);
    verification::retract_unreported(&mut root, &config, &mut None, &events)
        .await
        .unwrap();
    let saved = store.load_session(&root.id).await.unwrap().unwrap();
    assert!(saved
        .task_list
        .unwrap()
        .items
        .iter()
        .all(|item| item.status == TaskItemStatus::Pending && item.evidence.is_empty()));
}
