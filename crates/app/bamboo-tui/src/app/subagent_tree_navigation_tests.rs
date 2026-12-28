use super::*;
use crate::api::types::{SessionTreeKind, SessionTreeSummary};

fn summary(id: &str, parent: Option<&str>, root: &str, depth: u32) -> SessionTreeSummary {
    let mut value = SessionTreeSummary::placeholder(id);
    value.kind = if parent.is_some() {
        SessionTreeKind::Child
    } else {
        SessionTreeKind::Root
    };
    value.title = id.to_string();
    value.parent_session_id = parent.map(str::to_string);
    value.root_session_id = root.to_string();
    value.spawn_depth = depth;
    value
}

fn tree(active: &str, children: &[SessionTreeSummary]) -> SubagentTreeState {
    let active_summary = children
        .iter()
        .find(|summary| summary.id == active)
        .cloned()
        .expect("active summary");
    let mut tree = SubagentTreeState::new(1, active.to_string());
    tree.install_root(active_summary);
    tree.install_page(children.to_vec(), children.len(), 100, 0, None);
    tree
}

fn child_approval(parent: &str, child: &str, request: &str) -> QueuedChildApproval {
    QueuedChildApproval {
        record: ChildApprovalRecord {
            parent_session_id: parent.to_string(),
            child_session_id: child.to_string(),
            child_attempt: 1,
            request_id: request.to_string(),
            tool_name: "Write".to_string(),
            permission: "write_file".to_string(),
            resource: format!("/workspace/{child}.txt"),
            created_at: "2026-08-15T00:00:00Z".to_string(),
            updated_at: "2026-08-15T00:00:00Z".to_string(),
            version: 2,
            state: ChildApprovalState::Pending,
            approved: None,
            reason: None,
        },
        authoritative: true,
    }
}

#[test]
fn child_open_and_parent_return_restore_exact_cached_ui_state() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("root".to_string());
    app.chat.history_loaded = true;
    app.chat.textarea = TextArea::from(["parent draft".to_string()]);
    app.chat.textarea.move_cursor(CursorMove::Jump(0, 6));
    app.chat.scroll_offset = 17;
    app.chat.auto_scroll = false;
    app.chat.focused_block = Some("parent:block".to_string());
    app.chat.block_ui.insert(
        "parent:block".to_string(),
        ConversationBlockUiState {
            expanded: true,
            scroll: 4,
            diff_wrap: true,
        },
    );

    let child_context_id = app.allocate_context_id();
    let mut child_context = SessionUiContext::blank(child_context_id);
    child_context.chat.session_id = Some("child".to_string());
    child_context.chat.history_loaded = true;
    child_context.chat.textarea = TextArea::from(["child draft".to_string()]);
    app.cache_context(child_context);

    let graph = vec![
        summary("root", None, "root", 0),
        summary("child", Some("root"), "root", 1),
    ];
    let mut root_tree = tree("root", &graph);
    root_tree.move_selection(1);
    assert_eq!(root_tree.selected_id(), Some("child"));
    app.subagent_tree = Some(root_tree);
    app.open_selected_subagent_session();
    assert_eq!(app.chat.session_id.as_deref(), Some("child"));

    let mut child_tree = tree("child", &graph);
    child_tree.select_first();
    assert_eq!(child_tree.selected_id(), Some("root"));
    app.subagent_tree = Some(child_tree);
    app.open_selected_subagent_session();

    assert_eq!(app.chat.session_id.as_deref(), Some("root"));
    assert_eq!(app.chat.textarea.lines(), ["parent draft"]);
    assert_eq!(app.chat.textarea.cursor(), (0, 6));
    assert_eq!(app.chat.scroll_offset, 17);
    assert!(!app.chat.auto_scroll);
    assert_eq!(app.chat.focused_block.as_deref(), Some("parent:block"));
    assert_eq!(
        app.chat.block_ui["parent:block"],
        ConversationBlockUiState {
            expanded: true,
            scroll: 4,
            diff_wrap: true,
        }
    );
}

#[test]
fn clicking_a_live_child_opens_its_chat_and_parent_return_preserves_the_draft() {
    use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
    use ratatui::backend::TestBackend;
    use ratatui::layout::Rect;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("root".into());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.chat.textarea = TextArea::from(["draft for the parent".to_string()]);
    app.chat.textarea.move_cursor(CursorMove::Jump(0, 6));
    app.chat.sub_agents.push(SubAgentDisplay {
        child_session_id: "child".into(),
        title: Some("Review tests".into()),
        status: "running".into(),
        error: None,
    });

    let mut child = SessionUiContext::blank(app.allocate_context_id());
    child.chat.history_loaded = true;
    child.chat.session_id = Some("child".into());
    child.chat.parent_session_id = Some("root".into());
    app.cache_context(child);

    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| {
            crate::ui::render_workspace(
                frame,
                &app,
                Rect::new(0, 2, 60, 16),
                Rect::new(0, 19, 60, 1),
            );
        })
        .unwrap();
    let buffer = terminal.backend().buffer();
    let (column, row) = (0..buffer.area.height)
        .find_map(|row| {
            let line: String = (0..buffer.area.width)
                .map(|column| buffer[(column, row)].symbol())
                .collect();
            let index = line.find("Open chat")?;
            Some((line[..index].chars().count() as u16, row))
        })
        .expect("the child row has an open-chat link");
    for kind in [
        MouseEventKind::Down(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        app.handle_mouse(MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        });
    }
    assert_eq!(app.chat.session_id.as_deref(), Some("child"));
    assert_eq!(app.parent_session_id(), Some("root"));

    app.handle_workspace_action(WorkspaceAction {
        action: ActionId::OpenParentSession,
        tab: Tab::Chat,
        context_id: app.workspace_context_id(),
    });
    assert_eq!(app.chat.session_id.as_deref(), Some("root"));
    assert!(app.chat.streaming);
    assert_eq!(app.chat.textarea.lines(), ["draft for the parent"]);
    assert_eq!(app.chat.textarea.cursor(), (0, 6));
}

#[test]
fn pending_permission_jump_selects_the_exact_child_request_after_suspension() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("root".to_string());
    app.chat.history_loaded = true;
    app.pending_child_approvals = VecDeque::from([
        child_approval("root", "child-a", "request-a"),
        child_approval("root", "child-b", "request-b"),
    ]);
    let graph = vec![
        summary("root", None, "root", 0),
        summary("child-a", Some("root"), "root", 1),
        summary("child-b", Some("root"), "root", 1),
    ];
    let mut state = tree("root", &graph);
    state.sync_pending_permissions([("root", "child-a"), ("root", "child-b")]);
    state.move_selection(2);
    assert_eq!(state.selected_id(), Some("child-b"));
    app.subagent_tree = Some(state);

    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "child-b".into(),
        status: "suspended".into(),
        error: None,
    })
    .unwrap();
    app.open_selected_subagent_pending();

    let question = app.pending_question.as_ref().expect("child modal opened");
    assert!(matches!(
        &question.kind,
        ActiveQuestionKind::ChildApproval(child)
            if child.child_session_id == "child-b" && child.request_id == "request-b"
    ));
}

#[test]
fn pending_clarification_jump_opens_the_selected_child_context_after_suspension() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("root".to_string());
    app.chat.history_loaded = true;

    let child_context_id = app.allocate_context_id();
    let mut child_context = SessionUiContext::blank(child_context_id);
    child_context.chat.session_id = Some("child".to_string());
    child_context.chat.history_loaded = true;
    let pending = PendingQuestion {
        has_pending_question: true,
        question: "Choose a target".to_string(),
        options: Some(vec!["A".to_string(), "B".to_string()]),
        allow_custom: false,
        tool_call_id: Some("question-1".to_string()),
        tool_name: Some("ask".to_string()),
        source: Some("pause_tool".to_string()),
        interaction_kind: Some(PendingInteractionKind::Clarification),
        permission_request: None,
        tool_arguments: None,
        proposed_file_change: None,
        tool_arguments_truncated: false,
    };
    child_context.pending_question = Some(ActiveQuestion::from_pending(
        "child-question".to_string(),
        "child".to_string(),
        &pending,
        String::new(),
    ));
    app.cache_context(child_context);

    let mut child = summary("child", Some("root"), "root", 1);
    child.has_pending_question = true;
    let graph = vec![summary("root", None, "root", 0), child];
    let mut state = tree("root", &graph);
    state.move_selection(1);
    app.subagent_tree = Some(state);

    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "child".into(),
        status: "suspended".into(),
        error: None,
    })
    .unwrap();
    app.open_selected_subagent_pending();

    assert_eq!(app.chat.session_id.as_deref(), Some("child"));
    assert_eq!(
        app.pending_question
            .as_ref()
            .map(|question| question.session_id.as_str()),
        Some("child")
    );
}

#[test]
fn pending_permission_on_the_active_session_reopens_its_own_request() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("root".to_string());
    app.chat.history_loaded = true;
    let pending = PendingQuestion {
        has_pending_question: true,
        question: "Allow the command?".to_string(),
        options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
        allow_custom: false,
        tool_call_id: Some("permission-1".to_string()),
        tool_name: Some("Bash".to_string()),
        source: Some("permission_gate".to_string()),
        interaction_kind: Some(PendingInteractionKind::Permission),
        permission_request: None,
        tool_arguments: None,
        proposed_file_change: None,
        tool_arguments_truncated: false,
    };
    app.dismissed_question = Some(ActiveQuestion::from_pending(
        "root-permission".to_string(),
        "root".to_string(),
        &pending,
        String::new(),
    ));

    let graph = vec![summary("root", None, "root", 0)];
    let mut state = tree("root", &graph);
    state.mark_waiting_permission("root", "permission for Bash".to_string());
    app.subagent_tree = Some(state);

    app.open_selected_subagent_pending();

    assert_eq!(app.chat.session_id.as_deref(), Some("root"));
    assert_eq!(
        app.pending_question
            .as_ref()
            .map(|question| question.session_id.as_str()),
        Some("root")
    );
}

#[test]
fn forwarded_progress_cannot_cross_update_a_sibling_row() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("root".to_string());
    app.chat.current_execution_started = true;
    let graph = vec![
        summary("root", None, "root", 0),
        summary("child-a", Some("root"), "root", 1),
        summary("child-b", Some("root"), "root", 1),
    ];
    app.subagent_tree = Some(tree("root", &graph));

    app.handle_sse_event(AgentEvent::SubAgentEvent {
        child_session_id: "child-a".to_string(),
        event: Box::new(AgentEvent::RunnerProgress {
            session_id: "child-b".to_string(),
            round_count: 9,
        }),
    })
    .unwrap();
    assert_eq!(
        app.subagent_tree.as_ref().unwrap().nodes["child-a"].status(),
        SubagentTreeStatus::Idle,
        "a mismatched nested identity must not change the envelope row"
    );
    assert_eq!(
        app.subagent_tree.as_ref().unwrap().nodes["child-a"].round_count,
        None
    );
    assert_eq!(
        app.subagent_tree.as_ref().unwrap().nodes["child-b"].round_count,
        None
    );

    app.handle_sse_event(AgentEvent::SubAgentEvent {
        child_session_id: "child-a".to_string(),
        event: Box::new(AgentEvent::RunnerProgress {
            session_id: "child-a".to_string(),
            round_count: 3,
        }),
    })
    .unwrap();
    assert_eq!(
        app.subagent_tree.as_ref().unwrap().nodes["child-a"].round_count,
        Some(3)
    );
}
