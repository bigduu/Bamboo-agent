use super::*;

fn canonical_change() -> (String, String) {
    let unified = "--- a/demo.rs\n+++ b/demo.rs\n@@ -1,1 +1,1 @@\n-old\n+new\n@@ -20,1 +20,2 @@\n tail\n+extra".to_string();
    let payload = serde_json::json!({
        "operation": "Edit",
        "message": "Edited file",
        "file_path": "/workspace/demo.rs",
        "workspace": "/workspace",
        "checkpoint": {
            "created": true,
            "id": "checkpoint",
            "path": "/checkpoints/demo.rs",
            "size_bytes": 4
        },
        "diff": {
            "format": "unified",
            "unified": unified,
            "old_line_count": 20,
            "new_line_count": 21,
            "added_lines": 2,
            "removed_lines": 1,
            "old_trailing_newline": true,
            "new_trailing_newline": true,
            "truncated": false
        }
    })
    .to_string();
    (payload, unified)
}

fn focused_diff_app() -> (App, String, String) {
    let (payload, unified) = canonical_change();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.current_turn_id = Some("turn".to_string());
    app.chat.current_tool_calls.push(ToolCallDisplay {
        id: "change".to_string(),
        tool_name: "Edit".to_string(),
        arguments: "{}".to_string(),
        result: Some(payload),
        stream_output: String::new(),
        error: None,
        phase: "complete".to_string(),
    });
    let block_id = tool_block_id("turn", "change");
    app.chat.register_block(block_id.clone());
    app.chat.focused_block = Some(block_id.clone());
    app.chat.content_width.set(80);
    (app, block_id, unified)
}

#[test]
fn focused_diff_hunks_wrap_and_exact_copy_are_independent() {
    let (mut app, block_id, unified) = focused_diff_app();

    app.jump_focused_diff_hunk(true);
    let first = app.chat.block_ui[&block_id].scroll;
    assert!(first > 0);
    assert!(app.chat.block_ui[&block_id].expanded);
    assert_eq!(app.status_message, "Diff hunk 1/2");

    app.jump_focused_diff_hunk(true);
    let second = app.chat.block_ui[&block_id].scroll;
    assert!(second > first);
    assert_eq!(app.status_message, "Diff hunk 2/2");

    app.jump_focused_diff_hunk(false);
    assert_eq!(app.chat.block_ui[&block_id].scroll, first);

    app.toggle_focused_diff_wrap();
    assert!(!app.chat.block_ui[&block_id].diff_wrap);
    assert_eq!(app.chat.block_ui[&block_id].scroll, 0);
    app.toggle_focused_diff_wrap();
    assert!(app.chat.block_ui[&block_id].diff_wrap);

    let copied = app
        .conversation_blocks()
        .into_iter()
        .find(|block| block.id == block_id)
        .unwrap()
        .copy_text();
    assert_eq!(copied, unified);
}

#[test]
fn permission_diff_requires_complete_server_supplied_payload_and_copies_exact_text() {
    let (payload, unified) = canonical_change();
    let canonical: serde_json::Value = serde_json::from_str(&payload).unwrap();
    let request = PermissionRequest {
        request_id: "request".to_string(),
        request_generation: "generation".to_string(),
        session_id: "session".to_string(),
        workspace_path: Some("/workspace".to_string()),
        tool_name: "Edit".to_string(),
        permission_type: PermissionType::WriteFile,
        resource: "/workspace/demo.rs".to_string(),
        operation_summary: "edit demo.rs".to_string(),
        risk_level: RiskLevel::Medium,
        reason_code: PermissionReasonCode::ConfiguredAlwaysAsk,
        effective_mode: EffectivePermissionMode::Default,
        bypass_requested: false,
        auto_approve_requested: false,
        policy_revision: 1,
        matched_rule: None,
        allowed_decisions: Vec::new(),
        suggested_matchers: Vec::new(),
    };
    let pending = PendingQuestion {
        has_pending_question: true,
        question: "Allow edit?".to_string(),
        options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
        allow_custom: false,
        tool_call_id: Some("request".to_string()),
        tool_name: Some("Edit".to_string()),
        source: Some("permission".to_string()),
        interaction_kind: Some(PendingInteractionKind::Permission),
        permission_request: Some(request),
        tool_arguments: Some(
            serde_json::json!({"file_path": "/workspace/demo.rs", "patch": "model text"}),
        ),
        proposed_file_change: Some(canonical),
        tool_arguments_truncated: false,
    };
    let mut active = ActiveQuestion::from_pending(
        "permission:block".to_string(),
        "session".to_string(),
        &pending,
        String::new(),
    );
    active.inspecting = true;
    active.inspect_scroll = u16::MAX;
    let ActiveQuestionKind::Permission(permission) = &mut active.kind else {
        panic!("typed permission expected");
    };
    permission.inspect_target = Some(PermissionInspectTarget::Request);

    assert!(permission.proposed_file_change().is_some());
    let exact = permission.inspector_text();
    assert!(exact.contains("PROPOSED FILE CHANGE"));
    assert!(exact.ends_with(&unified));

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.pending_question = Some(active);
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let rendered = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(rendered.contains("PROPOSED"));
    assert!(rendered.contains("+ new"));

    let ActiveQuestionKind::Permission(permission) =
        &mut app.pending_question.as_mut().unwrap().kind
    else {
        unreachable!()
    };
    permission.proposed_file_change = None;
    assert!(permission.proposed_file_change().is_none());
    assert!(!permission.inspector_text().contains("PROPOSED FILE CHANGE"));
}
