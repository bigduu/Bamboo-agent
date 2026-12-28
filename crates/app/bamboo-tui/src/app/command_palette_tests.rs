use super::*;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};

fn key(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::empty())
}

fn modified_key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
    KeyEvent::new(code, modifiers)
}

fn command(name: &str, command_type: &str, source: &str) -> CommandItem {
    CommandItem {
        id: format!("{command_type}-{source}-{name}"),
        name: name.to_string(),
        display_name: name.replace('-', " "),
        description: format!("{source} {command_type} for {name}"),
        command_type: command_type.to_string(),
        category: None,
        tags: None,
        metadata: serde_json::json!({ "source": source }),
    }
}

fn install_test_palette(
    app: &mut App,
    trigger: CommandPaletteTrigger,
    input: &str,
    entries: Vec<CommandPaletteEntry>,
) {
    app.command_palette_epoch = app.command_palette_epoch.wrapping_add(1);
    let mut palette = CommandPalette {
        epoch: app.command_palette_epoch,
        session_id: app.chat.session_id.clone(),
        trigger,
        input: input.to_string(),
        entries,
        visible: Vec::new(),
        selected: 0,
        loading: false,
        resolving: false,
        resolving_key: None,
        error: None,
        original_composer: ComposerSnapshot::capture(&app.chat),
        hitboxes: RefCell::new(Vec::new()),
        mouse_pressed_item: None,
    };
    palette.refresh_filter(None);
    app.command_palette = Some(palette);
}

#[tokio::test]
async fn leading_slash_opens_palette_and_escape_preserves_exact_composer() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.textarea.insert_str("draft text");
    app.chat.textarea.move_cursor(CursorMove::Jump(0, 0));
    let before = ComposerSnapshot::capture(&app.chat);

    app.handle_chat_key(key(KeyCode::Char('/'))).await.unwrap();
    assert_eq!(
        app.command_palette.as_ref().map(|palette| palette.trigger),
        Some(CommandPaletteTrigger::Slash)
    );
    app.handle_command_palette_key(key(KeyCode::Char('r')));
    app.handle_command_palette_key(key(KeyCode::Char('e')));
    app.handle_command_palette_key(key(KeyCode::Char('v')));
    assert_eq!(app.command_palette.as_ref().unwrap().search_query(), "rev");
    app.handle_command_palette_key(key(KeyCode::Esc));

    assert!(app.command_palette.is_none());
    assert!(before.still_matches(&app.chat));

    app.chat.textarea.move_cursor(CursorMove::End);
    app.handle_chat_key(key(KeyCode::Char('/'))).await.unwrap();
    assert!(app.command_palette.is_none());
    assert_eq!(app.chat.textarea.lines(), ["draft text/"]);
}

#[test]
fn leading_loop_command_stages_exactly_what_the_user_typed() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Slash,
        "loop 5m check the build",
        Vec::new(),
    );

    app.activate_command_palette_selection();

    assert!(app.command_palette.is_none());
    assert_eq!(app.chat.textarea.lines(), ["/loop 5m check the build"]);
    assert!(!app.chat.streaming);
}

#[test]
fn slash_query_filters_live_while_preserving_arguments() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let entries = vec![
        CommandPaletteEntry::Server(Box::new(command("review", "prompt", "workspace"))),
        CommandPaletteEntry::Server(Box::new(command("release", "workflow", "project"))),
    ];
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Slash,
        "rv production now",
        entries,
    );

    let palette = app.command_palette.as_ref().unwrap();
    assert_eq!(palette.search_query(), "rv");
    assert_eq!(palette.arguments(), "production now");
    assert_eq!(palette.visible, [0]);
    assert_eq!(palette.selected_entry().unwrap().display_name(), "review");
}

#[test]
fn server_source_precedence_is_first_wins_and_builtins_remain_distinct() {
    let mut workspace = command("review", "prompt", "workspace");
    workspace.description = "workspace winner".to_string();
    let mut global = command("review", "prompt", "global");
    global.description = "global duplicate".to_string();
    let entries = merged_command_palette_entries(vec![
        workspace,
        global,
        command("review", "workflow", "project"),
    ]);

    assert!(matches!(
        entries.first(),
        Some(CommandPaletteEntry::Builtin(_))
    ));
    let server = entries
        .iter()
        .filter_map(|entry| match entry {
            CommandPaletteEntry::Server(command) => Some(command),
            CommandPaletteEntry::Builtin(_) => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(server.len(), 2);
    assert_eq!(server[0].description, "workspace winner");
    assert_eq!(server[0].metadata["source"], "workspace");
    assert_eq!(server[1].command_type, "workflow");
}

#[tokio::test]
async fn ctrl_k_is_global_and_stop_remains_available_while_streaming() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Config;
    app.chat.streaming = true;

    app.handle_key(modified_key(KeyCode::Char('k'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    let palette = app.command_palette.as_mut().unwrap();
    let stop = palette
        .visible
        .iter()
        .position(|index| {
            matches!(
                palette.entries.get(*index),
                Some(CommandPaletteEntry::Builtin(ActionId::StopRun))
            )
        })
        .unwrap();
    palette.selected = stop;

    app.activate_command_palette_selection();
    assert!(!app.chat.streaming);
    assert!(app.command_palette.is_none());
    assert_eq!(app.status_message, "Stopped");
}

#[tokio::test]
async fn catalog_failure_and_stale_epoch_leave_composer_and_palette_interactive() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.set_keymap(
        Keymap::from_json(
            r#"{"bindings":[
                    {"context":"command-palette","action":"refresh","keys":["F10"]}
                ]}"#,
        )
        .unwrap(),
        None,
    );
    app.chat.session_id = Some("session-1".to_string());
    app.chat.textarea.insert_str("keep this draft");
    app.chat.textarea.move_cursor(CursorMove::Jump(0, 4));
    let before = ComposerSnapshot::capture(&app.chat);
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Global,
        "",
        builtin_command_palette_entries(),
    );
    let epoch = app.command_palette.as_ref().unwrap().epoch;
    app.command_palette.as_mut().unwrap().loading = true;

    app.handle_event(AppEvent::CommandCatalogLoaded {
        epoch,
        session_id: Some("session-1".to_string()),
        result: Err("offline".to_string()),
    })
    .await
    .unwrap();
    let palette = app.command_palette.as_ref().unwrap();
    assert!(!palette.loading);
    assert!(palette
        .error
        .as_deref()
        .is_some_and(|error| error.contains("offline")));
    assert!(palette.error.as_deref().unwrap().contains("F10 retries"));
    assert!(!palette.error.as_deref().unwrap().contains("Ctrl+R"));
    assert!(before.still_matches(&app.chat));

    app.command_palette.as_mut().unwrap().epoch = epoch.wrapping_add(1);
    app.handle_event(AppEvent::CommandCatalogLoaded {
        epoch,
        session_id: Some("session-1".to_string()),
        result: Ok(CommandListResponse {
            commands: vec![command("stale", "prompt", "global")],
            total: 1,
        }),
    })
    .await
    .unwrap();
    assert!(app
        .command_palette
        .as_ref()
        .unwrap()
        .entries
        .iter()
        .all(|entry| !matches!(entry, CommandPaletteEntry::Server(_))));
    assert!(before.still_matches(&app.chat));
}

#[tokio::test]
async fn catalog_result_requires_the_same_active_session() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-1".to_string());
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Global,
        "",
        builtin_command_palette_entries(),
    );
    let epoch = app.command_palette.as_ref().unwrap().epoch;
    app.command_palette.as_mut().unwrap().loading = true;
    app.chat.session_id = Some("session-2".to_string());

    app.handle_event(AppEvent::CommandCatalogLoaded {
        epoch,
        session_id: Some("session-1".to_string()),
        result: Ok(CommandListResponse {
            commands: vec![command("wrong-session", "prompt", "workspace")],
            total: 1,
        }),
    })
    .await
    .unwrap();

    let palette = app.command_palette.as_ref().unwrap();
    assert!(palette.loading);
    assert!(palette
        .entries
        .iter()
        .all(|entry| !matches!(entry, CommandPaletteEntry::Server(_))));
}

#[tokio::test]
async fn catalog_refresh_preserves_selection_and_exposes_mcp_server_source() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-1".to_string());
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Global,
        "",
        builtin_command_palette_entries(),
    );
    let palette = app.command_palette.as_mut().unwrap();
    palette.selected = palette
        .visible
        .iter()
        .position(|index| {
            matches!(
                palette.entries.get(*index),
                Some(CommandPaletteEntry::Builtin(ActionId::OpenConfigTab))
            )
        })
        .unwrap();
    palette.loading = true;
    let epoch = palette.epoch;
    let selected_key = palette.selected_entry().unwrap().key();
    let mut mcp = command("filesystem/read", "mcp", "unused");
    mcp.metadata = serde_json::json!({
        "serverId": "filesystem",
        "originalName": "read_file"
    });

    app.handle_event(AppEvent::CommandCatalogLoaded {
        epoch,
        session_id: Some("session-1".to_string()),
        result: Ok(CommandListResponse {
            commands: vec![mcp],
            total: 1,
        }),
    })
    .await
    .unwrap();

    let palette = app.command_palette.as_ref().unwrap();
    assert_eq!(palette.selected_entry().unwrap().key(), selected_key);
    let mcp = palette
        .entries
        .iter()
        .find(|entry| matches!(entry, CommandPaletteEntry::Server(_)))
        .unwrap();
    assert_eq!(mcp.source_label(), "filesystem");
    assert!(command_search_text(mcp).contains("read_file"));
}

#[tokio::test]
async fn ctrl_r_refresh_preserves_a_server_command_selection() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-1".to_string());
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Global,
        "",
        merged_command_palette_entries(vec![
            command("review", "prompt", "workspace"),
            command("summarize", "prompt", "global"),
        ]),
    );
    let palette = app.command_palette.as_mut().unwrap();
    palette.selected = palette
        .visible
        .iter()
        .position(|index| {
            palette
                .entries
                .get(*index)
                .is_some_and(|entry| entry.key() == "server:prompt:review")
        })
        .unwrap();
    let selected_key = palette.selected_entry().unwrap().key();

    app.handle_command_palette_key(modified_key(KeyCode::Char('r'), KeyModifiers::CONTROL));
    let epoch = app.command_palette.as_ref().unwrap().epoch;
    assert_eq!(
        app.command_palette
            .as_ref()
            .unwrap()
            .selected_entry()
            .unwrap()
            .key(),
        selected_key,
        "refresh must retain the old catalog until its replacement arrives"
    );

    app.handle_event(AppEvent::CommandCatalogLoaded {
        epoch,
        session_id: Some("session-1".to_string()),
        result: Ok(CommandListResponse {
            commands: vec![
                command("summarize", "prompt", "global"),
                command("review", "prompt", "workspace"),
            ],
            total: 2,
        }),
    })
    .await
    .unwrap();

    assert_eq!(
        app.command_palette
            .as_ref()
            .unwrap()
            .selected_entry()
            .unwrap()
            .key(),
        selected_key
    );
}

#[test]
fn active_session_rebind_reloads_scope_without_touching_draft_or_query() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.textarea.insert_str("exact draft");
    app.chat.textarea.move_cursor(CursorMove::Jump(0, 5));
    let before = ComposerSnapshot::capture(&app.chat);
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Global,
        "config",
        merged_command_palette_entries(vec![command("old", "prompt", "global")]),
    );
    let old_epoch = app.command_palette.as_ref().unwrap().epoch;
    app.chat.session_id = Some("session-2".to_string());

    app.rebind_command_palette_to_active_session();

    let palette = app.command_palette.as_ref().unwrap();
    assert_ne!(palette.epoch, old_epoch);
    assert_eq!(palette.session_id.as_deref(), Some("session-2"));
    assert_eq!(palette.input, "config");
    assert!(palette
        .entries
        .iter()
        .all(|entry| matches!(entry, CommandPaletteEntry::Builtin(_))));
    assert!(before.still_matches(&app.chat));
}

#[tokio::test]
async fn workflow_resolution_populates_preview_and_never_auto_sends() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-1".to_string());
    app.chat.textarea.insert_str("original");
    app.chat.textarea.move_cursor(CursorMove::Jump(0, 3));
    let workflow = command("release", "workflow", "project");
    let entry = CommandPaletteEntry::Server(Box::new(workflow.clone()));
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Slash,
        "release production now",
        vec![entry.clone()],
    );
    let palette = app.command_palette.as_mut().unwrap();
    palette.resolving = true;
    palette.resolving_key = Some(entry.key());
    let epoch = palette.epoch;

    app.handle_event(AppEvent::CommandResolved {
        epoch,
        session_id: Some("session-1".to_string()),
        command_key: entry.key(),
        result: Ok(CommandDetail {
            id: workflow.id,
            name: workflow.name,
            content: "Review the release plan".to_string(),
            command_type: "workflow".to_string(),
            metadata: serde_json::Value::Null,
        }),
    })
    .await
    .unwrap();

    assert!(app.command_palette.is_none());
    assert_eq!(
        app.chat.textarea.lines(),
        ["Review the release plan", "", "production now"]
    );
    assert!(!app.chat.streaming);
    assert!(app.chat.messages.is_empty());
    assert!(app.status_message.contains("review; Enter sends"));
}

#[tokio::test]
async fn stale_resolution_cannot_replace_draft() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-1".to_string());
    app.chat.textarea.insert_str("untouched");
    let before = ComposerSnapshot::capture(&app.chat);
    let prompt = command("review", "prompt", "workspace");
    let entry = CommandPaletteEntry::Server(Box::new(prompt.clone()));
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Slash,
        "review",
        vec![entry.clone()],
    );
    let palette = app.command_palette.as_mut().unwrap();
    palette.resolving = true;
    palette.resolving_key = Some(entry.key());
    let stale_epoch = palette.epoch;
    palette.epoch = stale_epoch.wrapping_add(1);

    app.handle_event(AppEvent::CommandResolved {
        epoch: stale_epoch,
        session_id: Some("session-1".to_string()),
        command_key: entry.key(),
        result: Ok(CommandDetail {
            id: prompt.id,
            name: prompt.name,
            content: "must not land".to_string(),
            command_type: "prompt".to_string(),
            metadata: serde_json::Value::Null,
        }),
    })
    .await
    .unwrap();

    assert!(before.still_matches(&app.chat));
    assert!(app.command_palette.is_some());
}

#[tokio::test]
async fn resolution_failure_keeps_exact_draft_and_returns_to_editing() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-1".to_string());
    app.chat.textarea.insert_str("keep me");
    app.chat.textarea.move_cursor(CursorMove::Jump(0, 2));
    let before = ComposerSnapshot::capture(&app.chat);
    let prompt = command("review", "prompt", "workspace");
    let entry = CommandPaletteEntry::Server(Box::new(prompt));
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Slash,
        "review src",
        vec![entry.clone()],
    );
    let palette = app.command_palette.as_mut().unwrap();
    palette.resolving = true;
    palette.resolving_key = Some(entry.key());
    let epoch = palette.epoch;

    app.handle_event(AppEvent::CommandResolved {
        epoch,
        session_id: Some("session-1".to_string()),
        command_key: entry.key(),
        result: Err("server unavailable".to_string()),
    })
    .await
    .unwrap();

    let palette = app.command_palette.as_ref().unwrap();
    assert!(!palette.resolving);
    assert!(palette
        .error
        .as_deref()
        .is_some_and(|error| error.contains("server unavailable")));
    assert!(before.still_matches(&app.chat));
    app.handle_command_palette_key(key(KeyCode::Backspace));
    assert_eq!(app.command_palette.as_ref().unwrap().input, "review sr");
}

#[test]
fn skill_and_mcp_selection_only_insert_existing_slash_semantics() {
    for command_type in ["skill", "mcp"] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        let server = command("inspect", command_type, "server");
        install_test_palette(
            &mut app,
            CommandPaletteTrigger::Slash,
            "inspect src/main.rs",
            vec![CommandPaletteEntry::Server(Box::new(server))],
        );

        app.activate_command_palette_selection();

        assert_eq!(app.chat.textarea.lines(), ["/inspect src/main.rs"]);
        assert!(!app.chat.streaming);
        assert!(app.chat.messages.is_empty());
        assert!(app.command_palette.is_none());
    }
}

#[test]
fn mouse_click_activates_the_same_selected_entry_as_keyboard() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Global,
        "",
        vec![CommandPaletteEntry::Builtin(ActionId::ShowHelp)],
    );
    app.command_palette
        .as_ref()
        .unwrap()
        .hitboxes
        .borrow_mut()
        .push(CommandPaletteHitbox {
            index: 0,
            x: 10,
            y: 5,
            width: 20,
            height: 2,
        });
    let mouse = |kind| MouseEvent {
        kind,
        column: 12,
        row: 6,
        modifiers: KeyModifiers::empty(),
    };

    app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left)));
    app.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left)));

    assert!(app.command_palette.is_none());
    assert!(app.help_visible);
}

#[tokio::test]
async fn catalog_change_between_mouse_down_and_up_cancels_activation() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-1".to_string());
    install_test_palette(
        &mut app,
        CommandPaletteTrigger::Global,
        "",
        vec![CommandPaletteEntry::Builtin(ActionId::ShowHelp)],
    );
    let epoch = app.command_palette.as_ref().unwrap().epoch;
    app.command_palette
        .as_ref()
        .unwrap()
        .hitboxes
        .borrow_mut()
        .push(CommandPaletteHitbox {
            index: 0,
            x: 10,
            y: 5,
            width: 20,
            height: 2,
        });
    let mouse = |kind| MouseEvent {
        kind,
        column: 12,
        row: 6,
        modifiers: KeyModifiers::empty(),
    };

    app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left)));
    assert_eq!(
        app.command_palette.as_ref().unwrap().mouse_pressed_item,
        Some(0)
    );

    app.handle_event(AppEvent::CommandCatalogLoaded {
        epoch,
        session_id: Some("session-1".to_string()),
        result: Ok(CommandListResponse {
            commands: vec![command("review", "prompt", "workspace")],
            total: 1,
        }),
    })
    .await
    .unwrap();
    assert_eq!(
        app.command_palette.as_ref().unwrap().mouse_pressed_item,
        None
    );

    app.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left)));

    assert!(app.command_palette.is_some());
    assert_eq!(app.chat.session_id.as_deref(), Some("session-1"));
    assert!(!app.help_visible);
}
