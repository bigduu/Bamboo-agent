use super::*;
use bamboo_agent_core::AgentEvent;

#[actix_web::test]
async fn fresh_chat_answers_after_a_single_guide_read() {
    const GUIDE: &str =
        "Label: CORAL-42\nTest: python3 -m unittest discover -s checks\nCopies: 7\nReserve: 2\n";
    const ANSWER: &str = "CORAL-42，python3 -m unittest discover -s checks，5";
    let home = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let guide = workspace.join("guide.txt");
    std::fs::write(&guide, GUIDE).unwrap();
    let (send, mut requests) = mpsc::unbounded_channel();
    let provider = Arc::new(LocalProvider {
        requests: send,
        calls: AtomicUsize::new(0),
        max_requests: 6,
    });
    let state = web::Data::new(Box::pin(host(&root, provider)).await);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(bamboo_server::configure_routes),
    )
    .await;
    let created = owner_post!(
        app,
        "/api/v1/chat",
        &json!({
            "message":"只用 Read 读取当前工作区的 guide.txt，告诉我标签、测试命令和可用份数（总数减预留）。请用一行回答，不运行命令，不改文件，不用其他工具或子代理。",
            "workspace_path":workspace,
            "model":native_work::MODEL
        }),
        StatusCode::ACCEPTED
    );
    let id = created["session_id"].as_str().unwrap();
    let mut events = state.get_session_event_sender(id).await.subscribe();
    let mut reads = 0;
    let mut answers = 0;
    await_within(WAIT, async {
        loop {
            tokio::select! {
                Some(request) = requests.recv() => {
                    if request.tools.is_empty() {
                        let _ = request.reply.send(LLMChunk::Token("Guide".into()));
                    } else if let Some(receipt) = request.messages.iter().find(|m| m.tool_call_id.as_deref() == Some("guide-read")) {
                        assert!(receipt.content.contains("CORAL-42") && receipt.content.contains("Reserve: 2"));
                        answers += 1;
                        let _ = request.reply.send(LLMChunk::Token(ANSWER.into()));
                    } else {
                        reads += 1;
                        assert_eq!(reads, 1);
                        model_tool(request, "guide-read", "Read", json!({"file_path":guide}));
                    }
                }
                event = events.recv() => match event.unwrap() {
                    AgentEvent::Complete { .. } => break,
                    AgentEvent::Error { message, .. } => panic!("chat failed: {message}"),
                    _ => {}
                }
            }
        }
    }).await;
    assert_eq!(reads, 1);
    assert!((1..=2).contains(&answers));
    let saved = await_within(WAIT, async {
        loop {
            let session = state.storage.expect_session(id).await;
            if session.last_run_status().as_deref() == Some("completed") {
                break session;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        saved
            .messages
            .iter()
            .filter(|m| m.tool_call_id.as_deref() == Some("guide-read"))
            .count(),
        1
    );
    assert_eq!(
        saved
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::Assistant)
            .unwrap()
            .content,
        ANSWER
    );
    assert_eq!(std::fs::read_to_string(guide).unwrap(), GUIDE);
}
