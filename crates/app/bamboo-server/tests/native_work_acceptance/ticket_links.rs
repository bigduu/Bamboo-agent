//! Follow the actual persisted assignment in each direction through model tools.
use super::*;

const MANAGER: &str = "project_manager_work";

pub(super) async fn supervisor_read(state: &AppState, id: &str) -> Value {
    let supervisor = state
        .storage
        .load_root_authority(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    project_tool(
        state,
        &supervisor,
        "session_history",
        json!({"action":"inspect","session_id":id}),
        true,
    )
    .await
}

pub(super) async fn manager_read(state: &AppState, manager: &Session, id: &str) -> Value {
    let result = project_tool(
        state,
        manager,
        MANAGER,
        json!({"action":"inspect_sessions","session_ids":[id]}),
        true,
    )
    .await;
    result["sessions"][0].clone()
}

pub(super) async fn running(
    state: &AppState,
    manager: &Session,
    session: &Session,
    ticket: &str,
    assignment: &str,
    run: &str,
) {
    let row = manager_read(state, manager, &session.id).await;
    assert_eq!(row["followup_blocker"], "tracked_work", "{row}");
    assert!(row["followup_ref"].is_null());
    assert!(row["running_run_id"].is_null());
    let link = &row["ticket_link"];
    assert_eq!(link["ticket_id"], ticket, "{row}");
    assert_eq!(row["worker_match"]["route"], "inspect_ticket");
    assert_eq!(link["assignment_id"], assignment);
    assert_eq!(link["execution_kind"], "managed_root");
    assert_eq!(link["run_id"], run);
    assert_eq!(link["is_current"], true);
    assert_eq!(link["accepted"], false);
    assert_eq!(link["ticket_state"], "active");
    assert!(link.to_string().len() < 1024);
    let page = project_tool(
        state,
        manager,
        MANAGER,
        json!({"action":"list_sessions", "query":session.id}),
        true,
    )
    .await;
    assert_eq!(page["sessions"][0]["ticket_link"], *link);
    let read = project_tool(
        state,
        manager,
        MANAGER,
        json!({"action":"read_session","session_id":session.id}),
        true,
    )
    .await;
    assert_eq!(read["session"]["ticket_link"], *link);
    let detail = project_tool(
        state,
        manager,
        MANAGER,
        json!({"action":"inspect","work_id":link["ticket_id"]}),
        true,
    )
    .await;
    let current = &detail["execution"]["current"];
    assert_eq!(current["assignment_id"], assignment);
    assert_eq!(current["session_id"], session.id, "{current}");
    assert_eq!(current["session_created_at"], json!(session.created_at));
    assert_eq!(current["run_id"], run);
    assert_eq!(detail["execution"]["history"], json!([]));
    let supervisor = supervisor_read(state, &session.id).await;
    assert_eq!(supervisor["ticket_link"], *link, "{supervisor}");
    assert_eq!(supervisor["worker_match"]["route"], "inspect_ticket");
    assert_eq!(supervisor["followup_blocker"], "tracked_work");
    let caller = state
        .storage
        .load_root_authority(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    // Authorize the exact tool action in this fixture so that the call
    // reaches the Ticket admission check instead of pausing for permission.
    use bamboo_tools::permission::{PermissionMatcher, PermissionMatcherKind, PermissionType};
    state
        .permission_checker
        .permission_config()
        .unwrap()
        .grant_typed_scoped_session_permission(
            &caller.id,
            PermissionType::ExecuteCommand,
            PermissionMatcher {
                id: "ticket-followup-target".into(),
                kind: PermissionMatcherKind::ExactResource,
                value: format!("session_control followup {}", session.id),
            },
        )
        .unwrap();
    let generation = state
        .session_inbox
        .inspect(&session.id)
        .await
        .unwrap()
        .generation;
    let denied = invoke_project_tool(
        state,
        &caller,
        "session_control",
        json!({
            "action":"followup", "target_session_id":session.id,
            "target_ref":supervisor["current_user_target"], "operation_id":uuid::Uuid::new_v4(),
            "message":"bypass"
        }),
    )
    .await;
    let detail = match denied {
        Err(error) => error.to_string(),
        Ok(ToolOutcome::Completed(result)) if !result.success => result.result,
        other => panic!("expected a Ticket denial, received {other:?}"),
    };
    assert!(detail.contains("tracked_work"), "{detail}");
    assert_eq!(
        state
            .session_inbox
            .inspect(&session.id)
            .await
            .unwrap()
            .generation,
        generation
    );
    worker_followups::grant_batch(state, manager);
    let denied = project_tool(state, manager, MANAGER, json!({
        "action":"followup_sessions",
        "instructions":[{"session_id":session.id,"target_ref":assignment,"message":"bypass", "operation_id":uuid::Uuid::new_v4()}]
    }), false).await;
    assert_eq!(denied["results"][0]["code"], "tracked_work", "{denied}");
}

pub(super) async fn submitted(
    state: &AppState,
    manager: &Session,
    ticket: &str,
    id: &str,
    submission: &str,
) -> bamboo_domain::ProjectId {
    let row = manager_read(state, manager, id).await;
    let link = &row["ticket_link"];
    assert_eq!(link["ticket_state"], "submitted", "{row}");
    assert_eq!(link["submission_id"], submission);
    assert_eq!(link["accepted"], false);
    assert_eq!(link["is_current"], false);
    let detail = project_tool(
        state,
        manager,
        MANAGER,
        json!({"action":"inspect","work_id":ticket}),
        true,
    )
    .await;
    assert!(detail["execution"]["current"].is_null());
    let actions = detail["capabilities"]["actions"].as_array().unwrap();
    let find = |name: &str| actions.iter().find(|row| row["action"] == name).unwrap();
    assert_eq!(find("accept")["responsible"], "user");
    assert_eq!(find("reject")["route"], "manage");
    assert!(find("reject")["blocker"].is_null());
    let previous = &detail["execution"]["history"][0];
    assert_eq!(previous["submission_id"], submission);
    assert_eq!(previous["run_id"], link["run_id"]);
    assert_eq!(previous["session_id"], id);
    let supervisor = state
        .storage
        .load_root_authority(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
        .await
        .unwrap()
        .unwrap();
    let args = json!({"action":"inspect","work_id":ticket,"project_id":link["project_id"]});
    let scoped = project_tool(
        state,
        &supervisor,
        "work_project_manager",
        args.clone(),
        true,
    )
    .await;
    assert_eq!(
        scoped["execution"]["history"],
        detail["execution"]["history"]
    );
    let mut wrong = args.clone();
    wrong["fixed_commit"] = scoped["execution"]["commit"].clone();
    project_tool(state, &supervisor, "work_project_manager", wrong, false).await;
    let other = state
        .project_store
        .create("Other isolated board", None)
        .unwrap();
    let mut wrong = args;
    wrong["project_id"] = json!(other.id);
    let denied = project_tool(state, &supervisor, "work_project_manager", wrong, false).await;
    assert!(!denied.to_string().contains(id));
    project_tool(
        state,
        manager,
        "work_project_manager",
        json!({"action":"inspect", "project_id":other.id, "work_id":ticket}),
        false,
    )
    .await;
    other.id
}

pub(super) async fn reassigned(
    state: &AppState,
    manager: &Session,
    previous: &Session,
    previous_submission: &str,
    mut start: Value,
    requests: &mut mpsc::UnboundedReceiver<native_work::ModelRequest>,
) {
    let ticket = start["work_id"].clone();
    start["operation_id"] = json!(uuid::Uuid::new_v4());
    // A new attempt after rejection must select the re-opened card. Only
    // the original operation may replay its historical dispatch receipt.
    let stale = project_tool(state, manager, MANAGER, start.clone(), false).await;
    assert_eq!(stale["error"], "revision_conflict");
    let detail = project_tool(
        state,
        manager,
        MANAGER,
        json!({"action":"inspect","work_id":ticket}),
        true,
    )
    .await;
    start["expected_record_revision"] = detail["ticket"]["record_revision"].clone();
    let launch = project_tool(state, manager, MANAGER, start, true).await;
    assert_eq!(launch["errors"], json!([]), "{launch}");
    let next = tokio::time::timeout(WAIT, requests.recv())
        .await
        .unwrap()
        .unwrap();
    let inspect = json!({"action":"inspect","work_id":ticket});
    let detail = project_tool(state, manager, MANAGER, inspect.clone(), true).await;
    let current = &detail["execution"]["current"];
    let history = &detail["execution"]["history"];
    assert_eq!(
        current["assignment_id"], launch["receipt"]["ids"]["assignment"],
        "{detail}"
    );
    assert_eq!(history.as_array().unwrap().len(), 1);
    assert_eq!(history[0]["session_id"], previous.id);
    assert_ne!(current["session_id"], previous.id);
    assert_ne!(current["run_id"], history[0]["run_id"]);
    let old = manager_read(state, manager, &previous.id).await;
    assert_eq!(
        old["ticket_link"]["assignment_id"],
        history[0]["assignment_id"]
    );
    assert_eq!(old["ticket_link"]["is_current"], false);
    assert_eq!(old["ticket_link"]["accepted"], false);
    assert_eq!(old["ticket_link"]["submission_id"], previous_submission);
    assert_eq!(history[0]["submission_id"], previous_submission);
    assert!(current["submission_id"].is_null());
    let new = manager_read(state, manager, current["session_id"].as_str().unwrap()).await;
    assert_eq!(new["ticket_link"]["ticket_id"], ticket);
    assert_eq!(new["ticket_link"]["is_current"], true);
    assert_eq!(new["ticket_link"]["run_id"], current["run_id"]);

    assert!(state.storage.delete_session(&previous.id).await.unwrap());
    for recreate in [false, true] {
        if recreate {
            let replacement = state
                .storage
                .recreate_root_session(&previous.id, native_work::MODEL)
                .await
                .unwrap();
            assert_ne!(replacement.created_at, previous.created_at);
            let observation = supervisor_read(state, &previous.id).await;
            assert!(observation["ticket_link"].is_null());
        }
        let detail = project_tool(state, manager, MANAGER, inspect.clone(), true).await;
        assert_eq!(detail["execution"]["current"], *current);
        let unavailable = &detail["execution"]["history"][0];
        assert_eq!(
            unavailable["blocker"], "session_unavailable",
            "{unavailable}"
        );
        assert!(unavailable["session_id"].is_null());
        assert!(unavailable["run_id"].is_null());
    }
    next.reply.send(LLMChunk::Token(RESULT.into())).unwrap();
}
