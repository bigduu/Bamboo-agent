use super::*;
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

fn press(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
    KeyEvent::new(code, modifiers)
}

#[tokio::test]
async fn remapped_global_action_drives_runtime_and_help_from_one_source() {
    let keymap = Keymap::from_json(
        r#"{"bindings":[
                {"context":"global","action":"show-help","keys":["F6"]}
            ]}"#,
    )
    .unwrap();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.set_keymap(keymap, None);

    app.handle_key(press(KeyCode::F(1), KeyModifiers::empty()))
        .await
        .unwrap();
    assert!(!app.help_visible);

    app.handle_key(press(KeyCode::F(6), KeyModifiers::empty()))
        .await
        .unwrap();
    assert!(app.help_visible);
    let help_entries = app.help_entries();
    assert!(help_entries
        .iter()
        .any(|entry| { entry.keys == "F6" && entry.description == "Global · Show help" }));
    assert!(!help_entries
        .iter()
        .any(|entry| { entry.keys == "F1" && entry.description == "Global · Show help" }));
}

#[tokio::test]
async fn shared_leader_reaches_global_action_from_chat() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.handle_key(press(KeyCode::Char('\\'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.pending_key_sequence.is_some());

    app.handle_key(press(KeyCode::Char('h'), KeyModifiers::empty()))
        .await
        .unwrap();
    assert!(app.help_visible);
    assert!(app.pending_key_sequence.is_none());
}

#[tokio::test]
async fn global_quit_preempts_a_pending_leader_at_runtime() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.handle_key(press(KeyCode::Char('\\'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.pending_key_sequence.is_some());

    app.handle_key(press(KeyCode::Char('c'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(!app.running);
    assert!(app.pending_key_sequence.is_none());
}

#[tokio::test]
async fn remapped_send_feedback_uses_the_resolved_binding() {
    let keymap = Keymap::from_json(
        r#"{"bindings":[
                {"context":"chat","action":"send-message","keys":["F12"]}
            ]}"#,
    )
    .unwrap();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.set_keymap(keymap, None);
    app.chat.streaming = true;
    app.handle_key(press(KeyCode::F(12), KeyModifiers::empty()))
        .await
        .unwrap();
    assert!(app.status_message.contains("F12 sends after completion"));
    assert!(!app.status_message.contains("Enter"));
}

#[tokio::test]
async fn rejected_printable_global_prefix_falls_back_without_swallowing_chat_text() {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "bamboo-tui-printable-prefix-{}-{unique}.json",
        std::process::id()
    ));
    std::fs::write(
        &path,
        r#"{"bindings":[
                {"context":"global","action":"show-help","keys":["g n"]}
            ]}"#,
    )
    .unwrap();
    let (keymap, warning) = Keymap::load(Some(&path));
    std::fs::remove_file(path).unwrap();
    assert!(warning
        .as_deref()
        .is_some_and(|message| message.contains("starts with a printable key")));

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.set_keymap(keymap, warning);
    app.handle_key(press(KeyCode::Char('g'), KeyModifiers::empty()))
        .await
        .unwrap();
    assert_eq!(app.chat.textarea.lines().join("\n"), "g");
    assert!(app.pending_key_sequence.is_none());
}

#[tokio::test]
async fn modified_text_release_and_repeat_events_keep_focus_and_mutations_safe() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.handle_key(press(KeyCode::Char('y'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    app.handle_key(press(KeyCode::Char('z'), KeyModifiers::ALT))
        .await
        .unwrap();
    for modifier in [KeyModifiers::SUPER, KeyModifiers::HYPER, KeyModifiers::META] {
        app.handle_key(press(KeyCode::Char('y'), modifier))
            .await
            .unwrap();
    }
    assert_eq!(app.chat.textarea.lines().join("\n"), "");

    app.help_visible = true;
    app.help_max_scroll.set(10);
    app.handle_key(KeyEvent::new_with_kind(
        KeyCode::Down,
        KeyModifiers::empty(),
        KeyEventKind::Repeat,
    ))
    .await
    .unwrap();
    assert_eq!(app.help_scroll, 1, "safe navigation may auto-repeat");

    app.help_visible = false;
    app.pending_delete = Some(("s1".to_string(), "Session".to_string()));
    app.handle_key(KeyEvent::new_with_kind(
        KeyCode::Char('y'),
        KeyModifiers::empty(),
        KeyEventKind::Repeat,
    ))
    .await
    .unwrap();
    assert!(
        app.pending_delete.is_some(),
        "repeat must not confirm delete"
    );

    app.handle_key(KeyEvent::new_with_kind(
        KeyCode::Char('y'),
        KeyModifiers::empty(),
        KeyEventKind::Release,
    ))
    .await
    .unwrap();
    assert!(app.pending_delete.is_some(), "release must be ignored");

    app.handle_key(press(KeyCode::Char('y'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(
        app.pending_delete.is_some(),
        "modified text must not confirm a destructive action"
    );

    for modifier in [KeyModifiers::SUPER, KeyModifiers::HYPER, KeyModifiers::META] {
        app.handle_key(press(KeyCode::Char('y'), modifier))
            .await
            .unwrap();
        assert!(
            app.pending_delete.is_some(),
            "{modifier:?}+y must not confirm a destructive action"
        );
    }

    app.handle_key(press(KeyCode::Char('y'), KeyModifiers::empty()))
        .await
        .unwrap();
    assert!(app.pending_delete.is_none(), "press confirms exactly once");
}
