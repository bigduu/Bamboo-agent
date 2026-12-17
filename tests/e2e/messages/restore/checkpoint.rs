use super::*;
use bamboo_agent_core::{
    tools::{FunctionCall, ToolCall},
    workspace_state, Tool, ToolCtx, ToolOutcome,
};
use bamboo_tools::tools::{
    file_change::{
        create_checkpoint,
        receipt::{digest, Receipt},
    },
    ReadTool, WriteTool,
};
use std::{fs, path::Path};

fn record(session: &mut Session, name: &str, id: &str, file: &Path, body: String) {
    session.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: json!({"file_path":file}).to_string(),
            },
        }]),
    ));
    session.add_message(Message::tool_result_with_status(id, body, true));
}

async fn write(session: &mut Session, id: &str, file: &Path, content: &str) {
    let mut ctx = ToolCtx::none(id);
    ctx.session_id = Some(session.id.as_str().into());
    ctx.executing_caller = Some(bamboo_domain::SessionCallerReference::from(&*session).into());
    if file.exists() {
        let mut read = ToolCtx::none(format!("read-{id}"));
        read.session_id = ctx.session_id.clone();
        ReadTool::new()
            .invoke(json!({"file_path":file}), read)
            .await
            .unwrap();
    }
    let ToolOutcome::Completed(result) = WriteTool::new()
        .invoke(json!({"file_path":file,"content":content}), ctx)
        .await
        .unwrap()
    else {
        panic!("write must complete")
    };
    assert!(
        result.success && result.result.contains("receipt_v1"),
        "{}",
        result.result
    );
    record(
        session,
        "Write",
        id,
        file,
        format!(
            "{}\n\n<post_tool_use_feedback>\nOK\n</post_tool_use_feedback>",
            result.result
        ),
    );
}

// Simulate a checkpoint-producing deletion. Shell removals never provide
// this evidence and must not be inferred from a missing file.
async fn recorded_delete(session: &mut Session, root: &Path, path: &Path) {
    let bytes = fs::read(path).unwrap();
    let mut checkpoint = create_checkpoint(path, Some(&bytes)).await.unwrap();
    fs::remove_file(path).unwrap();
    let receipt = Receipt {
        caller: bamboo_domain::SessionCallerReference::from(&*session),
        operation: "Delete".into(),
        call: "del".into(),
        workspace: root.into(),
        file: path.into(),
        backup: Some(checkpoint["path"].as_str().unwrap().into()),
        before: Some(digest(&bytes)),
        after: None,
    };
    checkpoint["receipt_v1"] = receipt.store().await.unwrap().into();
    record(
        session,
        "Delete",
        "del",
        path,
        json!({"checkpoint":checkpoint}).to_string(),
    );
}

fn request(verb: &str, body: serde_json::Value) -> test::TestRequest {
    test::TestRequest::post()
        .uri(&format!("/restore-workspace/checkpoint/{verb}"))
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .insert_header(("Host", "localhost"))
        .set_json(body)
}

#[actix_web::test]
async fn preview_rejects_changed_files_and_history_then_restores_only_recorded_changes() {
    let state = crate::e2e::common::create_test_app().await;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let other = tempfile::tempdir().unwrap();
    let created = root.join("created");
    let modified = root.join("modified");
    let deleted = root.join("deleted");
    let unrelated = root.join("untouched");
    fs::write(&modified, b"before").unwrap();
    fs::write(&deleted, [1, 0, 255]).unwrap();
    fs::write(other.path().join("created"), b"other").unwrap();
    let mut session = Session::new("restore-workspace", "test-model");
    session.set_workspace_path_meta(root.to_str().unwrap());
    workspace_state::publish_resolved_workspace(&session.id, root.clone());
    let user = Message::user("keep me");
    let target = user.id.clone();
    session.add_message(user);
    session.add_message(Message::assistant("later turn", None));
    write(&mut session, "create", &created, "new file").await;
    write(&mut session, "modify1", &modified, "middle").await;
    write(&mut session, "modify2", &modified, "after").await;
    recorded_delete(&mut session, &root, &deleted).await;
    session.add_message(Message::assistant("done", None));
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .route(
                "/{session_id}/checkpoint/preview",
                web::post().to(messages::preview_checkpoint),
            )
            .route(
                "/{session_id}/checkpoint/confirm",
                web::post().to(messages::confirm_checkpoint),
            ),
    )
    .await;
    let preview = || request("preview", json!({"target_message_id":target})).to_request();
    let confirm = |v: &serde_json::Value| {
        request(
            "confirm",
            json!({"target_message_id":target,"preview_token":v["preview_token"]}),
        )
        .to_request()
    };
    let before: serde_json::Value = test::call_and_read_body_json(&app, preview()).await;
    assert_eq!(
        before["files"],
        json!([
        {"path":"created","action":"remove_created"},
        {"path":"deleted","action":"restore_deleted"},
        {"path":"modified","action":"restore_modified"}]),
        "{before}"
    );
    assert_eq!(before["later_messages"][0]["excerpt"], "later turn");
    assert_eq!(fs::read(&created).unwrap(), b"new file");
    assert!(!deleted.exists());
    assert_eq!(fs::read(&modified).unwrap(), b"after");
    fs::write(&modified, b"user edit").unwrap();
    let blocked = test::call_service(&app, confirm(&before)).await;
    assert_eq!(blocked.status(), 409);
    assert_eq!(fs::read(&modified).unwrap(), b"user edit");
    assert!(created.exists() && !deleted.exists());
    let mut current = state
        .storage
        .load_session(&session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.messages.len(), session.messages.len());
    fs::write(&modified, b"after").unwrap();
    current.add_message(Message::user("another turn"));
    state.storage.save_session(&current).await.unwrap();
    assert_eq!(
        test::call_service(&app, confirm(&before)).await.status(),
        409
    );
    assert_eq!(fs::read(&modified).unwrap(), b"after");
    assert!(created.exists() && !deleted.exists());
    fs::write(&unrelated, b"mine").unwrap();
    // Exercise the actor boundary that a plain Session::new fixture misses.
    let mut activation = bamboo_engine::execution::reserve_session_preparation(
        &state.agent,
        &state.agent_runners,
        &session.id,
    )
    .await
    .unwrap();
    activation
        .bind_root_actor(&state.agent, &current)
        .await
        .unwrap();
    assert!(activation.root_actor_writer().is_some());
    activation
        .finish(bamboo_domain::ActorActivationFinish::Succeeded)
        .await;
    let mut unfenced = current.clone();
    unfenced.messages.truncate(1);
    unfenced.clear_derived_context_state();
    assert!(state.storage.save_session(&unfenced).await.is_err());
    let fresh: serde_json::Value = test::call_and_read_body_json(&app, preview()).await;
    let result: serde_json::Value = test::call_and_read_body_json(&app, confirm(&fresh)).await;
    assert_eq!(result["success"], true, "{result}");
    assert_eq!(result["target_message_id"], target);
    assert_eq!(result["restore_files"], true);
    assert_eq!(result["preview_token"], fresh["preview_token"]);
    let restored = state
        .storage
        .load_session(&session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.messages.len(), 1);
    assert_eq!(restored.messages[0].id, target);
    assert_eq!(fs::read(&modified).unwrap(), b"before");
    assert_eq!(fs::read(&deleted).unwrap(), [1, 0, 255]);
    assert!(!created.exists());
    assert_eq!(fs::read(&unrelated).unwrap(), b"mine");
    assert_eq!(fs::read(other.path().join("created")).unwrap(), b"other");
    assert_eq!(
        test::call_service(&app, confirm(&fresh)).await.status(),
        409
    );
}
