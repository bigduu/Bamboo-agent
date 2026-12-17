//! Native HTTP / tool execution / persisted history restore in an isolated workspace.
use super::*;

struct CheckpointProvider(PathBuf);

#[async_trait]
impl LLMProvider for CheckpointProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let chunk = if let Some(result) = messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("write-checkpoint"))
        {
            assert_eq!(result.tool_success, Some(true), "{}", result.content);
            LLMChunk::Token("Created the file.".into())
        } else {
            LLMChunk::ToolCalls(vec![ToolCall {
                id: "write-checkpoint".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Write".into(),
                    arguments: json!({"file_path":self.0,"content":"native checkpoint"})
                        .to_string(),
                },
            }])
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(chunk),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[actix_web::test]
async fn native_checkpoint_reverts_an_actual_completed_write() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let workspace = home.path().canonicalize().unwrap().join("project");
    std::fs::create_dir(&workspace).unwrap();
    let path = workspace.join("created.txt");
    let state = state(home.path(), Arc::new(CheckpointProvider(path.clone()))).await;
    let id = "native-completed-checkpoint";
    seed(&state, id).await;
    patch_reader_fixture_permission(
        &state,
        id,
        SessionPermissionMode::Default,
        SessionPermissionMode::Bypass,
    )
    .await;
    let (status, receipt) = http(
        &state,
        "/api/v1/chat",
        json!({"session_id":id,"message":"Create the test file","workspace_path":workspace}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    let target = receipt["message_id"].as_str().unwrap();
    let terminal = done(&state, id).await;
    assert!(matches!(terminal, AgentStatus::Completed), "{terminal:?}");
    let router = state.agent.activation_router().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while router.current_run_id(id).await.is_some() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"native checkpoint");
    let before = state.storage.load_session(id).await.unwrap().unwrap();
    assert!(before
        .messages
        .iter()
        .any(|m| m.tool_call_id.as_deref() == Some("write-checkpoint")
            && m.content.contains("receipt_v1")));
    let url = format!("/api/v1/sessions/{id}/checkpoint");
    let (status, preview) = http(
        &state,
        &format!("{url}/preview"),
        json!({"target_message_id":target}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{preview}");
    assert_eq!(
        preview["files"],
        json!([{"path":"created.txt","action":"remove_created"}])
    );
    let (status, ack) = http(
        &state,
        &format!("{url}/confirm"),
        json!({"target_message_id":target,"preview_token":preview["preview_token"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ack}");
    assert_eq!(ack["restore_files"], true);
    assert!(!path.exists());
    let saved = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(saved.messages.last().unwrap().id, target);
}
