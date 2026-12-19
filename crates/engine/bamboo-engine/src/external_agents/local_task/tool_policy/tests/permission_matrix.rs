//! Exercise the local delegated Actor's live tool ceiling against real files.
use super::*;
use bamboo_tools::BuiltinToolExecutorBuilder;

async fn dispatch(
    tools: &dyn ToolExecutor,
    owner: &str,
    call: &ToolCall,
) -> Result<ToolResult, ToolError> {
    let mut ctx = ToolExecutionContext::none(&call.id);
    ctx.session_id = Some(owner);
    ctx.auto_approve_permissions = true;
    tools.execute_with_context(call, ctx).await
}

#[tokio::test]
async fn delegated_read_only_auto_checks_effects_and_rejects_a_retired_actor_after_reopen() {
    let fixture = Fixture::new().await;
    let mut child = fixture.child.clone();
    let mut runtime = bamboo_domain::AgentRuntimeState::new("tool-run");
    runtime.read_only = true;
    child.agent_runtime_state = Some(runtime);
    let parent = Arc::new(
        BuiltinToolExecutorBuilder::new()
            .with_filesystem_tool("Read")
            .unwrap()
            .with_filesystem_tool("Write")
            .unwrap()
            .build(),
    );
    let bind = |store| {
        LocalChildTools::new(
            parent.clone(),
            vec!["Read".into(), "Write".into()],
            &child,
            store,
            fixture.owner.clone(),
            None,
        )
        .unwrap()
    };
    let delegated = bind(fixture.store.clone());
    let names: Vec<_> = delegated
        .list_tools()
        .into_iter()
        .map(|s| s.function.name)
        .collect();
    assert_eq!(names, ["Read"]);

    let workspace = tempfile::tempdir().unwrap();
    let file = workspace.path().canonicalize().unwrap().join("note.txt");
    let mut write = call("Write");
    write.function.arguments = json!({"file_path":file, "content":"fixture-note"}).to_string();
    let mut read = call("Read");
    read.id = "read-fixture".into();
    read.function.arguments = json!({"file_path":file}).to_string();

    // The identical write is executable on the underlying tool. The Child
    // cannot create the file or later replace it after a successful read.
    assert!(matches!(
        dispatch(&delegated, &child.id, &write).await,
        Err(ToolError::NotFound(_))
    ));
    assert!(!file.exists());
    assert!(
        dispatch(parent.as_ref(), &child.root_session_id, &write)
            .await
            .unwrap()
            .success
    );
    let result = dispatch(&delegated, &child.id, &read).await.unwrap();
    assert!(result.success && result.result.contains("fixture-note"));
    write.function.arguments = json!({"file_path":file, "content":"unexpected"}).to_string();
    assert!(matches!(
        dispatch(&delegated, &child.id, &write).await,
        Err(ToolError::NotFound(_))
    ));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "fixture-note");
    assert!(matches!(
        dispatch(&delegated, &child.root_session_id, &read).await,
        Err(ToolError::Execution(message)) if message.contains("owner changed")
    ));

    fixture
        .store
        .finish_activation(
            &fixture.owner.fence,
            chrono::Utc::now(),
            ActorActivationFinish::Cancelled,
        )
        .await
        .unwrap();
    assert!(matches!(
        dispatch(&delegated, &child.id, &read).await,
        Err(ToolError::Execution(message)) if message.contains("fence rejected")
    ));
    drop((delegated, fixture.store));
    let reopened = bamboo_storage::SessionStoreV2::new(fixture._home.path().into())
        .await
        .unwrap();
    let replay = bind(Arc::new(reopened));
    assert!(matches!(
        dispatch(&replay, &child.id, &read).await,
        Err(ToolError::Execution(message)) if message.contains("fence rejected")
    ));
}
