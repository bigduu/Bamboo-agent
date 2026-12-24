use bamboo_domain::session::history::RECENT_HISTORY_MESSAGE_LIMIT as LIMIT;
use bamboo_domain::{FunctionCall, Message, Session, Storage, ToolCall};
use bamboo_storage::SessionStoreV2;
use std::io;

#[tokio::test]
async fn reopened_index_and_visible_history_keep_distinct_counts() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let id = "reopened-history";
    let store = SessionStoreV2::new(home.path().into()).await?;
    let mut session = Session::new(id, "model");
    session.add_message(Message::user("older"));
    session.add_message(Message::assistant(
        "inspect",
        Some(vec![ToolCall {
            id: "read".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Read".into(),
                arguments: "{}".into(),
            },
        }]),
    ));
    let mut hidden = Message::user("internal");
    hidden.metadata = Some(serde_json::json!({"hidden_from_ui": true}));
    session.add_message(hidden);
    session.add_message(Message::tool_result("read", "done"));
    for i in 1..LIMIT {
        session.add_message(Message::user(format!("tail {i}")));
    }
    store.save_session(&session).await?;
    let mut runtime = store.load_runtime_control_plane(id).await?.unwrap();
    runtime
        .metadata
        .insert("goal.state".into(), r#"{"status":"active"}"#.into());
    store.save_runtime_state(&runtime).await?;
    store.flush_search_index().await;
    drop(store);

    let store = SessionStoreV2::new(home.path().into()).await?;
    let entries = store.session_list_snapshot().await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, id);
    assert_eq!(entries[0].message_count, session.messages.len());

    let recent = store.load_recent_session_history(id).await?.unwrap();
    assert_eq!(recent.scope.created_at, session.created_at);
    assert_eq!(
        recent.metadata["goal.state"],
        runtime.metadata["goal.state"]
    );
    assert_eq!(recent.total_message_count, LIMIT + 2);
    assert_eq!(recent.messages.len(), LIMIT + 1);
    assert_eq!(recent.messages[0].id, session.messages[1].id);
    assert!(recent.messages[1..]
        .iter()
        .map(|m| &m.id)
        .eq(session.messages[3..].iter().map(|m| &m.id)));
    let before = store
        .load_session_history_before(id, 1, LIMIT)
        .await?
        .unwrap();
    assert_eq!(
        before.window.total_message_count,
        recent.total_message_count
    );
    assert_eq!(before.boundary.unwrap().id, recent.messages[0].id);
    assert_eq!(before.window.messages.len(), 1);
    assert_eq!(before.window.messages[0].id, session.messages[0].id);
    Ok(())
}

#[tokio::test]
async fn recent_history_rejects_invalid_message_before_visible_tail() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().into()).await?;
    let id = "invalid-prefix";
    let mut session = Session::new(id, "model");
    for i in 0..=LIMIT {
        session.add_message(Message::user(format!("message {i}")));
    }
    store.save_session(&session).await?;
    store.flush_search_index().await;
    let path = store.sessions_root_dir().join(id).join("session.json");
    let mut main = serde_json::to_value(&session)?;
    tokio::fs::write(&path, serde_json::to_vec(&main)?).await?;
    assert_eq!(
        store
            .load_recent_session_history(id)
            .await?
            .unwrap()
            .messages
            .len(),
        LIMIT
    );
    main["messages"][0]["role"] = serde_json::json!("invalid");
    tokio::fs::write(path, serde_json::to_vec(&main)?).await?;
    assert!(store.load_recent_session_history(id).await.is_err());
    Ok(())
}
