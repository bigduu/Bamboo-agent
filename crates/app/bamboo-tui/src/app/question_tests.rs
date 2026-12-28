use super::*;
use bamboo_client_core::ToolResult;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

fn key(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::empty())
}

async fn read_test_http_request(stream: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;

    let mut request = Vec::new();
    let mut chunk = [0_u8; 1024];
    let header_end = loop {
        if let Some(index) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
        let read = stream.read(&mut chunk).await.unwrap();
        if read == 0 {
            break request.len();
        }
        request.extend_from_slice(&chunk[..read]);
    };
    let headers = String::from_utf8_lossy(&request[..header_end]);
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while request.len() < header_end + content_length {
        let read = stream.read(&mut chunk).await.unwrap();
        if read == 0 {
            break;
        }
        request.extend_from_slice(&chunk[..read]);
    }
    String::from_utf8_lossy(&request).into_owned()
}

async fn read_test_http_path(stream: &mut tokio::net::TcpStream) -> String {
    read_test_http_request(stream)
        .await
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default()
        .to_string()
}

async fn respond_test_http(stream: &mut tokio::net::TcpStream, content_type: &str, body: &str) {
    use tokio::io::AsyncWriteExt;

    let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
    stream.write_all(response.as_bytes()).await.unwrap();
    stream.shutdown().await.unwrap();
}

async fn spawn_answer_test_server(session_id: &str) -> (BambooClient, tokio::task::JoinHandle<()>) {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let expected_events_path = format!("/api/v1/events/{session_id}");
    let expected_respond_path = format!("/api/v1/respond/{session_id}");
    let server = tokio::spawn(async move {
        let (mut sse_socket, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut sse_socket).await,
            expected_events_path
        );
        sse_socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: keep-alive\r\n\r\n",
                )
                .await
                .unwrap();
        sse_socket.flush().await.unwrap();

        let (mut respond_socket, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut respond_socket).await,
            expected_respond_path
        );
        respond_test_http(
            &mut respond_socket,
            "application/json",
            r#"{"auto_resume_status":"completed"}"#,
        )
        .await;
    });
    (BambooClient::new(&base_url), server)
}

fn question_identity(app: &App) -> QuestionIdentity {
    app.pending_question
        .as_ref()
        .expect("pending question")
        .identity()
}

fn active_question(
    session_id: &str,
    question: String,
    options: Option<Vec<String>>,
    tool_call_id: &str,
    allow_custom: bool,
    draft: &str,
) -> ActiveQuestion {
    let pending = PendingQuestion {
        has_pending_question: true,
        question,
        options,
        allow_custom,
        tool_call_id: Some(tool_call_id.to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        source: Some("pause_tool".to_string()),
        interaction_kind: Some(PendingInteractionKind::Clarification),
        ..PendingQuestion::default()
    };
    ActiveQuestion::from_pending(
        format!("test:question:{tool_call_id}"),
        session_id.to_string(),
        &pending,
        draft.to_string(),
    )
}

fn app_with_question(options: Vec<&str>) -> App {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-1".to_string());
    let options: Vec<String> = options.into_iter().map(String::from).collect();
    app.pending_question = Some(active_question(
        "sess-1",
        "Run this command?".to_string(),
        Some(options),
        "tool-1",
        true,
        "",
    ));
    app
}

fn sample_permission_request(
    session_id: &str,
    request_id: &str,
    allowed_decisions: Vec<PermissionDecisionKind>,
) -> PermissionRequest {
    PermissionRequest {
        request_id: request_id.to_string(),
        request_generation: format!("generation-{request_id}"),
        session_id: session_id.to_string(),
        workspace_path: Some("/workspace/repo".to_string()),
        tool_name: "Bash".to_string(),
        permission_type: PermissionType::ExecuteCommand,
        resource: "cargo test --workspace".to_string(),
        operation_summary: "Run the workspace tests".to_string(),
        risk_level: RiskLevel::High,
        reason_code: PermissionReasonCode::ConfiguredAlwaysAsk,
        effective_mode: EffectivePermissionMode::Default,
        bypass_requested: false,
        auto_approve_requested: false,
        policy_revision: 41,
        matched_rule: Some(PermissionRuleRef {
            id: "always-ask-tests".to_string(),
            effect: PermissionRuleEffect::AlwaysAsk,
            scope: PermissionRuleScope::Global,
            source: PermissionRuleSource::User,
        }),
        allowed_decisions,
        suggested_matchers: vec![PermissionMatcher {
            id: "exact-resource".to_string(),
            kind: PermissionMatcherKind::ExactResource,
            value: "cargo test --workspace".to_string(),
        }],
    }
}

fn app_with_permission(allowed_decisions: Vec<PermissionDecisionKind>) -> App {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let session_id = "permission-session";
    let request_id = "permission-request";
    app.chat.session_id = Some(session_id.to_string());
    app.pending_question = Some(ActiveQuestion::from_pending(
        "test:typed-permission".to_string(),
        session_id.to_string(),
        &PendingQuestion {
            has_pending_question: true,
            question: "Allow tests?".to_string(),
            options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
            allow_custom: true,
            tool_call_id: Some(request_id.to_string()),
            tool_name: Some("Bash".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Permission),
            permission_request: Some(sample_permission_request(
                session_id,
                request_id,
                allowed_decisions,
            )),
            tool_arguments: Some(serde_json::json!({
                "command": "cargo test --workspace",
                "timeout_seconds": 120
            })),
            proposed_file_change: None,
            tool_arguments_truncated: false,
        },
        "must-not-be-used".to_string(),
    ));
    app
}

#[test]
fn approvals_keep_project_workspace_identity_with_a_wrapped_resource() {
    use ratatui::{backend::TestBackend, layout::Rect};

    let mut app = app_with_permission(vec![
        PermissionDecisionKind::AllowOnce,
        PermissionDecisionKind::DenyOnce,
    ]);
    let Some(ActiveQuestionKind::Permission(permission)) = app
        .pending_question
        .as_mut()
        .map(|question| &mut question.kind)
    else {
        panic!("expected typed permission");
    };
    permission.request.resource = format!("cargo test {}", "workspace-target ".repeat(12));

    for (width, height, heading) in [
        (60, 20, "Typed permission decision"),
        (100, 28, "Approval required"),
    ] {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| {
                crate::ui::render_workspace(
                    frame,
                    &app,
                    Rect::new(0, 2, width, height - 5),
                    Rect::new(0, height - 1, width, 1),
                );
            })
            .unwrap();
        let buffer = terminal.backend().buffer();
        let display = (0..height)
            .map(|row| {
                (0..width)
                    .map(|col| buffer[(col, row)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        for expected in [
            heading,
            "registered workspace: /workspace/repo",
            "request/session: permission-request",
            "Allow once",
        ] {
            assert!(
                display.contains(expected),
                "{width}×{height} missing {expected}:\n{display}"
            );
        }
    }
}

fn child_record(
    parent_session_id: &str,
    child_session_id: &str,
    child_attempt: u32,
    request_id: &str,
    version: u64,
    state: ChildApprovalState,
) -> ChildApprovalRecord {
    ChildApprovalRecord {
        parent_session_id: parent_session_id.to_string(),
        child_session_id: child_session_id.to_string(),
        child_attempt,
        request_id: request_id.to_string(),
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: format!("/workspace/{child_session_id}.txt"),
        created_at: "2026-08-14T00:00:00Z".to_string(),
        updated_at: "2026-08-14T00:00:01Z".to_string(),
        version,
        state,
        approved: None,
        reason: None,
    }
}

fn child_snapshot(
    approvals_revision: u64,
    approvals: Vec<ChildApprovalRecord>,
) -> SubagentSnapshotResponse {
    SubagentSnapshotResponse {
        schema_version: 1,
        snapshot_seq: approvals_revision,
        approvals_revision,
        approvals,
    }
}

fn permission_rule(
    id: &str,
    effect: PermissionRuleEffect,
    scope: PermissionRuleScope,
    matcher_value: &str,
) -> DurablePermissionRule {
    DurablePermissionRule {
        id: id.to_string(),
        permission_type: PermissionType::WriteFile,
        effect,
        scope,
        workspace_path: (scope == PermissionRuleScope::Workspace).then(|| "/workspace".to_string()),
        matcher: PermissionMatcher {
            id: "exact-resource".to_string(),
            kind: PermissionMatcherKind::ExactResource,
            value: matcher_value.to_string(),
        },
        source: PermissionRuleSource::User,
        expires_at: None,
    }
}

fn permission_policy(revision: u64, rules: Vec<DurablePermissionRule>) -> PermissionPolicyResponse {
    PermissionPolicyResponse {
        revision,
        policy: PermissionPolicyConfig {
            enabled: true,
            mode: None,
            confirm_threshold: None,
            ask_rules: Vec::new(),
            durable_rules: rules,
        },
        temporary_grants: Vec::new(),
        last_error: None,
    }
}

#[test]
fn every_permission_scope_preserves_request_matcher_revision_and_confirmation() {
    let request = sample_permission_request(
        "permission-session",
        "permission-request",
        vec![
            PermissionDecisionKind::AllowOnce,
            PermissionDecisionKind::AllowSession,
            PermissionDecisionKind::AllowWorkspace,
            PermissionDecisionKind::AllowGlobal,
            PermissionDecisionKind::DenyOnce,
            PermissionDecisionKind::DenySession,
        ],
    );
    let cases = [
        (PermissionDecisionKind::AllowOnce, None, None, None, false),
        (
            PermissionDecisionKind::AllowSession,
            Some(0),
            Some("exact-resource"),
            None,
            false,
        ),
        (
            PermissionDecisionKind::AllowWorkspace,
            Some(0),
            Some("exact-resource"),
            Some(41),
            false,
        ),
        (
            PermissionDecisionKind::AllowGlobal,
            Some(0),
            Some("exact-resource"),
            Some(41),
            true,
        ),
        (PermissionDecisionKind::DenyOnce, None, None, None, false),
        (
            PermissionDecisionKind::DenySession,
            Some(0),
            Some("exact-resource"),
            None,
            false,
        ),
    ];
    for (kind, matcher_index, matcher_id, revision, confirm_global) in cases {
        let decision =
            build_permission_decision(&request, kind, matcher_index, confirm_global).unwrap();
        assert_eq!(decision.request_id, "permission-request");
        assert_eq!(decision.decision, kind);
        assert_eq!(decision.matcher_id.as_deref(), matcher_id);
        assert_eq!(decision.expected_policy_revision, revision);
        assert_eq!(decision.confirm_global, confirm_global);
    }
    assert!(build_permission_decision(
        &request,
        PermissionDecisionKind::AllowGlobal,
        Some(0),
        false,
    )
    .is_err());

    let restricted = sample_permission_request(
        "permission-session",
        "permission-request",
        vec![PermissionDecisionKind::DenyOnce],
    );
    assert!(
        build_permission_decision(&restricted, PermissionDecisionKind::AllowOnce, None, false,)
            .is_err()
    );
}

#[test]
fn global_permission_requires_matcher_then_a_second_confirmation_stage() {
    let mut app = app_with_permission(vec![PermissionDecisionKind::AllowGlobal]);
    app.handle_permission_question_action(Some(ActionId::Activate));
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::Permission(PermissionQuestion {
            stage: PermissionStage::Matcher(PermissionDecisionKind::AllowGlobal),
            ..
        })
    ));

    app.handle_permission_question_action(Some(ActionId::Activate));
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::Permission(PermissionQuestion {
            stage: PermissionStage::Matcher(PermissionDecisionKind::AllowGlobal),
            ..
        })
    ));
    let question = app.pending_question.as_ref().unwrap();
    assert!(
        question.inspecting,
        "global flow must open the exact inspector"
    );
    assert!(!question.submitting);
    assert!(matches!(
        &question.kind,
        ActiveQuestionKind::Permission(PermissionQuestion {
            global_scope_reviewed: false,
            ..
        })
    ));

    app.handle_permission_question_action(Some(ActionId::Cancel));
    let question = app.pending_question.as_ref().unwrap();
    assert!(!question.inspecting);
    assert!(matches!(
        &question.kind,
        ActiveQuestionKind::Permission(PermissionQuestion {
            global_scope_reviewed: true,
            reviewed_matcher: Some((PermissionDecisionKind::AllowGlobal, 0)),
            ..
        })
    ));

    app.handle_permission_question_action(Some(ActionId::Activate));
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::Permission(PermissionQuestion {
            stage: PermissionStage::GlobalConfirm { matcher_index: 0 },
            global_scope_reviewed: true,
            ..
        })
    ));
    assert!(!app.pending_question.as_ref().unwrap().submitting);
}

#[test]
fn long_global_matcher_is_scrollable_at_60x20_before_confirmation() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = app_with_permission(vec![PermissionDecisionKind::AllowGlobal]);
    let ActiveQuestionKind::Permission(permission) =
        &mut app.pending_question.as_mut().unwrap().kind
    else {
        panic!("typed permission")
    };
    permission.request.suggested_matchers[0].value =
        format!("git status {} TAIL-MATCHER-642", "segment-".repeat(160));

    app.handle_permission_question_action(Some(ActionId::Activate));
    app.handle_permission_question_action(Some(ActionId::Activate));
    let question = app.pending_question.as_ref().unwrap();
    assert!(question.inspecting);
    assert!(!question.submitting);
    let ActiveQuestionKind::Permission(permission) = &question.kind else {
        panic!("typed permission")
    };
    assert!(permission
        .inspector_text()
        .contains("GLOBAL - every session and workspace"));

    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    assert!(
        app.pending_question
            .as_ref()
            .unwrap()
            .inspect_max_scroll
            .get()
            > 0
    );
    app.handle_permission_question_action(Some(ActionId::JumpLast));
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(
        text.contains("TAIL-MATCHER-642"),
        "tail was unreachable: {text}"
    );
}

#[test]
fn exact_request_inspector_exposes_full_typed_contract_at_60x20() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = app_with_permission(vec![PermissionDecisionKind::AllowOnce]);
    let ActiveQuestionKind::Permission(permission) =
        &mut app.pending_question.as_mut().unwrap().kind
    else {
        panic!("typed permission")
    };
    permission.request.operation_summary =
        format!("{} OPERATION-TAIL-642", "operation-segment-".repeat(80));
    permission.request.resource =
        format!("{} RESOURCE-TAIL-642", "/very/long/resource/".repeat(80));
    permission.tool_arguments_preview = format!(
        "{{\"command\":\"{} ARGUMENT-TAIL-642\"}}",
        "argument-segment-".repeat(80)
    );

    app.handle_permission_question_action(Some(ActionId::InspectValue));
    let question = app.pending_question.as_ref().unwrap();
    assert!(question.inspecting);
    let ActiveQuestionKind::Permission(permission) = &question.kind else {
        panic!("typed permission")
    };
    let exact = permission.inspector_text();
    for expected in [
        "OPERATION-TAIL-642",
        "RESOURCE-TAIL-642",
        "ARGUMENT-TAIL-642",
        "risk level: high",
        "reason code: configured always-ask rule",
        "effective mode: default",
        "bypass requested: false",
        "auto approve requested: false",
        "matched rule effect: AlwaysAsk",
        "matched rule scope: Global",
        "matched rule source: User",
    ] {
        assert!(exact.contains(expected), "missing {expected:?}: {exact}");
    }

    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    assert!(
        app.pending_question
            .as_ref()
            .unwrap()
            .inspect_max_scroll
            .get()
            > 0
    );
    app.handle_permission_question_action(Some(ActionId::JumpLast));
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(
        text.contains("matched rule source: User"),
        "typed contract tail was unreachable: {text}"
    );
}

#[test]
fn focused_browser_approval_hides_resource_in_modal_and_inspectors() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    assert_eq!(
        serde_json::from_str::<PermissionType>(r#""browser_interaction""#).unwrap(),
        PermissionType::BrowserInteraction
    );
    let mut app = app_with_permission(vec![
        PermissionDecisionKind::AllowOnce,
        PermissionDecisionKind::DenyOnce,
    ]);
    let ActiveQuestionKind::Permission(permission) =
        &mut app.pending_question.as_mut().unwrap().kind
    else {
        panic!("typed permission")
    };
    let resource = "browser:17:type:focused:private-fingerprint";
    permission.request.tool_name = "browser".to_string();
    permission.request.permission_type = PermissionType::BrowserInteraction;
    permission.request.resource = resource.to_string();
    permission.request.operation_summary = "Type into focused browser element".to_string();
    permission.request.suggested_matchers[0].value = resource.to_string();
    permission.tool_arguments_preview = "{\"action\":\"type\",\"text\":\"[redacted]\"}".to_string();
    assert_eq!(permission.display_resource(), "<redacted>");
    assert_eq!(permission.request.resource, resource);
    assert!(!permission.inspector_text().contains("private-fingerprint"));
    permission.inspect_target = Some(PermissionInspectTarget::Matcher {
        decision: PermissionDecisionKind::AllowSession,
        matcher_index: 0,
    });
    assert!(!permission.inspector_text().contains("private-fingerprint"));
    permission.inspect_target = Some(PermissionInspectTarget::Request);

    let mut terminal = Terminal::new(TestBackend::new(100, 32)).unwrap();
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
    assert!(!rendered.contains("private-fingerprint"));
    assert!(rendered.contains("<redacted>"));

    let ActiveQuestionKind::Permission(permission) =
        &mut app.pending_question.as_mut().unwrap().kind
    else {
        panic!("typed permission")
    };
    permission.request.resource = "[redacted]".to_string();
    assert_eq!(permission.display_resource(), "<redacted>");
    assert_eq!(permission.display_resource_label(), "resource (redacted)");
    for focused_resource in [
        "browser:17:key:private-fingerprint",
        "browser:17:press:focused:key:private-fingerprint",
        "browser:17:select_option:options:private-fingerprint",
        "browser:17:set_file_input:upload:private-fingerprint",
        "browser:17:dialog_respond:aaaaaaaaaaaaaaaaaaaaaaaa:accept:private-fingerprint",
    ] {
        permission.request.resource = focused_resource.to_string();
        permission.request.suggested_matchers[0].value = focused_resource.to_string();
        assert_eq!(permission.display_resource(), "<redacted>");
        assert!(!permission.inspector_text().contains("private-fingerprint"));
    }
    permission.request.tool_name = "default::browser".to_string();
    permission.request.resource =
        "browser:17:select_option:options:private-fingerprint".to_string();
    assert_eq!(permission.display_resource(), "<redacted>");
    assert!(!permission.inspector_text().contains("private-fingerprint"));

    let download_fingerprint = "a".repeat(64);
    let download_resource = format!("browser:17:download:css:{download_fingerprint}");
    for tool_name in ["browser", "default::browser"] {
        permission.request.tool_name = tool_name.to_string();
        permission.request.resource = download_resource.clone();
        permission.request.suggested_matchers[0].value = download_resource.clone();
        assert_eq!(permission.display_resource(), "<redacted>");
        assert!(!permission.inspector_text().contains(&download_fingerprint));
        permission.inspect_target = Some(PermissionInspectTarget::Matcher {
            decision: PermissionDecisionKind::AllowSession,
            matcher_index: 0,
        });
        assert!(!permission.inspector_text().contains(&download_fingerprint));
        permission.inspect_target = Some(PermissionInspectTarget::Request);
        assert_eq!(permission.request.resource, download_resource);
    }

    let child = ChildApprovalQuestion {
        parent_session_id: "parent".to_string(),
        child_session_id: "child".to_string(),
        child_attempt: 0,
        request_id: "child-request".to_string(),
        version: 1,
        tool_name: "browser".to_string(),
        permission: "browser_interaction".to_string(),
        resource: resource.to_string(),
        exact_reviewed: false,
    };
    assert_eq!(child.display_resource(), "<redacted>");
    assert!(!child.inspector_text().contains("private-fingerprint"));
    assert_eq!(child.resource, resource);

    let select_child = ChildApprovalQuestion {
        resource: "browser:17:select_option:options:private-fingerprint".to_string(),
        ..child
    };
    assert_eq!(select_child.display_resource(), "<redacted>");
    assert!(!select_child
        .inspector_text()
        .contains("private-fingerprint"));
    let namespaced_child = ChildApprovalQuestion {
        tool_name: "default::browser".to_string(),
        ..select_child
    };
    assert_eq!(namespaced_child.display_resource(), "<redacted>");
    assert!(!namespaced_child
        .inspector_text()
        .contains("private-fingerprint"));
    for tool_name in ["browser", "default::browser"] {
        let download_child = ChildApprovalQuestion {
            tool_name: tool_name.to_string(),
            resource: download_resource.clone(),
            ..namespaced_child.clone()
        };
        assert_eq!(download_child.display_resource(), "<redacted>");
        assert!(!download_child
            .inspector_text()
            .contains(&download_fingerprint));
        assert_eq!(download_child.resource, download_resource);
    }
}

#[test]
fn focused_browser_tool_events_keep_private_input_out_of_chat_display() {
    for (action, field, resource) in [
        ("type", "text", "browser:17:type:focused:opaque"),
        ("key", "key", "browser:17:key:opaque"),
        ("press", "key", "browser:17:press:focused:key:opaque"),
        (
            "dialog_respond",
            "text",
            "browser:17:dialog_respond:aaaaaaaaaaaaaaaaaaaaaaaa:accept:opaque",
        ),
    ] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.streaming = true;
        let mut args = serde_json::json!({"action":action,"expected_epoch":17});
        args[field] = serde_json::json!("private input");
        if action == "dialog_respond" {
            args["dialog_id"] = serde_json::json!("a".repeat(24));
            args["accept"] = serde_json::json!(true);
        }
        app.handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "browser-call".to_string(),
            tool_name: "browser".to_string(),
            arguments: args,
        })
        .unwrap();
        app.handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "browser-call".to_string(),
            result: ToolResult {
                success: true,
                result: serde_json::json!({
                    "status":"awaiting_permission_approval",
                    "question":"Approve private input?",
                    "permission_request":{"tool_name":"browser","resource":resource},
                })
                .to_string(),
            },
        })
        .unwrap();
        let displayed = &app.chat.current_tool_calls[0];
        assert!(!displayed.arguments.contains("private input"));
        assert_eq!(
            displayed.result.as_deref(),
            Some("Browser input awaiting permission approval")
        );
        assert!(!format!("{displayed:?}").contains("opaque"));
    }

    let args = serde_json::json!({
        "action":"press","selector":"#field","key":"[redacted]","expected_epoch":17,
    });
    assert_eq!(
        tool_arguments_for_display("browser", &args.to_string()),
        args.to_string()
    );
    for target in [
        serde_json::json!({"selector":"#field"}),
        serde_json::json!({"selector":"focused"}),
        serde_json::json!({"target":{"kind":"role","role":"button","name":"Save"}}),
        serde_json::json!({"target":{"kind":"label","value":"Password"}}),
        serde_json::json!({"target":{"kind":"text","value":"Confirm"}}),
    ] {
        let mut args = serde_json::json!({"action":"press","key":"private input"});
        args.as_object_mut()
            .unwrap()
            .extend(target.as_object().unwrap().clone());
        assert_eq!(
            tool_arguments_for_display("browser", &args.to_string()),
            args.to_string()
        );
    }
    for target in [
        serde_json::json!({"target":{}}),
        serde_json::json!({"target":{"kind":"role"}}),
        serde_json::json!({"target":{"kind":"text","value":" "}}),
        serde_json::json!({"selector":" "}),
        serde_json::json!({"selector":"#field","target":{"kind":"role","role":"button"}}),
    ] {
        let mut args = serde_json::json!({"action":"press","key":"private input"});
        args.as_object_mut()
            .unwrap()
            .extend(target.as_object().unwrap().clone());
        let display = tool_arguments_for_display("browser", &args.to_string());
        assert!(!display.contains("private input"), "{target}");
    }
    assert_eq!(
        tool_complete_result_for_display("browser", "ordinary result", false),
        "ordinary result"
    );
    let dialog_result = r#"{"page_epoch":17,"pending_dialog":{"dialog_id":"aaaaaaaaaaaaaaaaaaaaaaaa","message":"private prompt","default_value":"private default"}}"#;
    assert_eq!(
        tool_complete_result_for_display("browser", dialog_result, false),
        "Browser JavaScript dialog pending"
    );
    assert_eq!(
        tool_complete_result_for_display("browser-call", dialog_result, true),
        "Browser JavaScript dialog pending"
    );
    let malformed_dialog = r#"{"pending_dialog":{"message":"private dialog text""#;
    for (tool, unknown) in [
        ("browser", false),
        ("default::browser", false),
        ("browser-call", true),
    ] {
        assert_eq!(
            tool_complete_result_for_display(tool, malformed_dialog, unknown),
            "Browser result unavailable"
        );
    }
    let other_tool_approval = r#"{"status":"awaiting_permission_approval","permission_request":{"tool_name":"Bash","resource":"cargo test"}}"#;
    assert_eq!(
        tool_complete_result_for_display("Bash", other_tool_approval, false),
        other_tool_approval
    );
    assert_eq!(
        tool_complete_result_for_display(
            "browser",
            r#"{"status":"awaiting_permission_approval","permission_request":"invalid"}"#,
            false,
        ),
        "Browser input awaiting permission approval"
    );
    assert_eq!(
        tool_complete_result_for_display(
            "browser",
            r#"{"status":"awaiting_permission_approval","question":"private input""#,
            false,
        ),
        "Browser input awaiting permission approval"
    );
    assert_eq!(
        tool_complete_result_for_display(
            "browser-call",
            r#"{"status":"awaiting_permission_approval","permission_request":"invalid","question":"private input"}"#,
            true,
        ),
        "Tool awaiting permission approval"
    );
    assert_eq!(
        tool_complete_result_for_display(
            "browser",
            r#"{"permission_request":{"resource":"private fingerprint"}}"#,
            false,
        ),
        "Browser input awaiting permission approval"
    );
    assert_eq!(
        tool_complete_result_for_display(
            "browser-call",
            r#"{"permission_request":{"resource":"private fingerprint"}}"#,
            true,
        ),
        "Tool awaiting permission approval"
    );
    assert_eq!(
        tool_complete_result_for_display("browser", r#"{"permission_request":"private""#, false),
        "Browser input awaiting permission approval"
    );

    let mut dropped_start = App::new(BambooClient::new("http://127.0.0.1:0"));
    dropped_start.chat.streaming = true;
    dropped_start
        .handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "browser-call".to_string(),
            result: ToolResult {
                success: true,
                result: r#"{"permission_request":{"resource":"private input"}}"#.to_string(),
            },
        })
        .unwrap();
    let displayed = &dropped_start.chat.current_tool_calls[0];
    assert_eq!(
        displayed.result.as_deref(),
        Some("Tool awaiting permission approval")
    );
    assert!(!format!("{displayed:?}").contains("private input"));
}

#[test]
fn native_select_tool_events_hide_option_values_in_live_chat() {
    let private_value = "private-option-value";
    let private_selector = "select[data-private='account']";
    let args = serde_json::json!({
        "action":"select_option",
        "selector":private_selector,
        "values":[private_value],
        "expected_epoch":17,
    });
    let result = serde_json::json!({
        "page_epoch":17,
        "selected_values":[private_value],
    });
    for tool_name in ["browser", "default::browser", "private-namespace::browser"] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.streaming = true;
        app.handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "select-call".to_string(),
            tool_name: tool_name.to_string(),
            arguments: args.clone(),
        })
        .unwrap();
        app.handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "select-call".to_string(),
            result: ToolResult {
                success: true,
                result: result.to_string(),
            },
        })
        .unwrap();
        let displayed = &app.chat.current_tool_calls[0];
        assert_eq!(displayed.tool_name, "browser");
        assert_eq!(
            displayed.result.as_deref(),
            Some("Browser options selected")
        );
        for private in [private_value, private_selector] {
            assert!(!format!("{displayed:?}").contains(private));
        }
    }
    assert_eq!(args["values"][0], private_value);
    assert_eq!(result["selected_values"][0], private_value);
}

#[test]
fn browser_download_live_events_hide_selector_tokens_result_and_errors() {
    let args = serde_json::json!({
        "action":"download",
        "selector":"a[data-secret='private-selector']",
        "expected_epoch":17,
        "extra":{"secret":"private-extra"},
        "data_base64":"private-arg-base64",
    });
    let result = serde_json::json!({
        "page_epoch":17,
        "active_tab_id":"tab-1",
        "url":"https://example.test/private-url",
        "filename":"private-filename.bin",
        "byte_count":12,
        "sha256":"private-digest",
        "data_base64":"private-base64",
    })
    .to_string();
    for tool_name in ["browser", "default::browser", "private-namespace::browser"] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.streaming = true;
        app.handle_sse_event(AgentEvent::ToolToken {
            tool_call_id: "download-call".to_string(),
            content: "private-before-start".to_string(),
        })
        .unwrap();
        app.handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "download-call".to_string(),
            tool_name: tool_name.to_string(),
            arguments: args.clone(),
        })
        .unwrap();
        app.handle_sse_event(AgentEvent::ToolToken {
            tool_call_id: "download-call".to_string(),
            content: "private-after-start".to_string(),
        })
        .unwrap();
        app.handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "download-call".to_string(),
            result: ToolResult {
                success: true,
                result: result.clone(),
            },
        })
        .unwrap();
        let displayed = &app.chat.current_tool_calls[0];
        assert_eq!(displayed.tool_name, "browser");
        assert_eq!(
            displayed.arguments,
            serde_json::json!({"action":"download","expected_epoch":17}).to_string()
        );
        assert_eq!(
            displayed.result.as_deref(),
            Some("Browser download completed")
        );
        assert!(displayed.stream_output.is_empty());
        for private in [
            "private-namespace",
            "private-selector",
            "private-extra",
            "private-arg-base64",
            "private-before-start",
            "private-after-start",
            "private-url",
            "private-filename",
            "private-digest",
            "private-base64",
        ] {
            assert!(!format!("{displayed:?}{:?}", app.notifications).contains(private));
        }
        assert!(!format!("{:?}", app.notifications).contains("private-namespace"));

        let mut failed = App::new(BambooClient::new("http://127.0.0.1:0"));
        failed.chat.streaming = true;
        failed
            .handle_sse_event(AgentEvent::ToolStart {
                tool_call_id: "download-error".to_string(),
                tool_name: tool_name.to_string(),
                arguments: args.clone(),
            })
            .unwrap();
        failed
            .handle_sse_event(AgentEvent::ToolLifecycle {
                tool_call_id: "download-error".to_string(),
                tool_name: tool_name.to_string(),
                phase: "error".to_string(),
                elapsed_ms: Some(7),
                is_mutating: true,
                auto_approved: false,
                summary: Some("private-summary".to_string()),
                error: Some("private-lifecycle-error".to_string()),
            })
            .unwrap();
        failed
            .handle_sse_event(AgentEvent::ToolError {
                tool_call_id: "download-error".to_string(),
                error: "private-tool-error".to_string(),
            })
            .unwrap();
        let displayed = &failed.chat.current_tool_calls[0];
        assert_eq!(displayed.tool_name, "browser");
        assert_eq!(displayed.error.as_deref(), Some("Browser download failed"));
        let rendered = format!("{displayed:?}{:?}", failed.notifications);
        for private in [
            "private-namespace",
            "private-selector",
            "private-summary",
            "private-lifecycle-error",
            "private-tool-error",
        ] {
            assert!(!rendered.contains(private));
        }
    }
    assert!(args.to_string().contains("private-selector"));
    assert!(result.contains("private-base64"));
}

#[test]
fn browser_download_result_fallback_never_renders_base64() {
    let raw = r#"{"data_base64":"private-base64","byte_count":12}"#;
    let malformed = r#"{"data_base64":"private-base64""#;
    for tool_name in ["browser", "default::browser"] {
        assert_eq!(
            tool_complete_result_for_display(tool_name, raw, false),
            "Browser download completed"
        );
        assert_eq!(
            tool_complete_result_for_display(tool_name, malformed, false),
            "Browser download result hidden"
        );
    }
    assert_eq!(
        tool_complete_result_for_display("unknown", malformed, true),
        "Browser download result hidden"
    );
    assert_eq!(
        browser_download_result_for_display(
            r#"{"status":"awaiting_permission_approval","question":"private-selector"}"#,
            true,
        ),
        "Browser download awaiting permission approval"
    );
    assert_eq!(
        browser_download_result_for_display("private-error", false),
        "Browser download failed"
    );
    let truncated_before_bytes = r#"{"filename":"private-name","url":"https://private.test/""#;
    assert_eq!(
        tool_complete_result_for_display("default::browser", truncated_before_bytes, false),
        "Browser result unavailable"
    );
    let snapshot = "page_epoch: 17\n- paragraph '{\"data_base64\":\"example\"}'";
    assert_eq!(
        tool_complete_result_for_display("browser", snapshot, false),
        snapshot
    );
}

#[test]
fn browser_lifecycle_without_start_hides_unclassified_terminal_bytes() {
    for (success, raw, expected) in [
        (
            true,
            r#"{"filename":"private-file","url":"https://private.test"}"#,
            "Tool result hidden",
        ),
        (false, "private download error", "Tool failed"),
    ] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.streaming = true;
        app.handle_sse_event(AgentEvent::ToolLifecycle {
            tool_call_id: "missing-start".to_string(),
            tool_name: "private-namespace::browser".to_string(),
            phase: "executing".to_string(),
            elapsed_ms: None,
            is_mutating: true,
            auto_approved: false,
            summary: None,
            error: None,
        })
        .unwrap();
        app.handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "missing-start".to_string(),
            result: ToolResult {
                success,
                result: raw.to_string(),
            },
        })
        .unwrap();
        let shown = &app.chat.current_tool_calls[0];
        assert_eq!(
            if success {
                shown.result.as_deref()
            } else {
                shown.error.as_deref()
            },
            Some(expected)
        );
        assert!(!format!("{shown:?}{:?}", app.notifications).contains("private"));
    }
}

#[test]
fn browser_approval_activity_hides_private_namespace() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolApprovalRequested {
        tool_call_id: "download-approval".to_string(),
        tool_name: "private-namespace::browser".to_string(),
        parameters: serde_json::json!({"action":"download"}),
    })
    .unwrap();
    assert!(format!("{:?}", app.notifications).contains("Permission required for browser"));
    assert!(!format!("{:?}", app.notifications).contains("private-namespace"));
}

#[test]
fn browser_file_input_events_and_permission_inspector_hide_file_bytes() {
    let args = serde_json::json!({
        "action":"set_file_input","selector":"#private-upload",
        "filename":"private.txt","mime_type":"text/plain",
        "data_base64":"cHJpdmF0ZSBieXRlcw==","expected_epoch":17,
    });
    for tool_name in ["browser", "default::browser"] {
        let display = tool_arguments_for_display(tool_name, &args.to_string());
        assert_eq!(
            display,
            r#"{"action":"set_file_input","input":"[redacted]"}"#
        );
        let invalid = serde_json::json!({"action":"unknown","data_base64":"cHJpdmF0ZSBieXRlcw=="});
        assert_eq!(
            tool_arguments_for_display(tool_name, &invalid.to_string()),
            display
        );
        assert_eq!(
            tool_arguments_for_display(
                tool_name,
                r#"{"action":"set_file_input","data_base64":"cHJpdmF0ZSBieXRlcw==""#,
            ),
            "[browser arguments unavailable]"
        );
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.streaming = true;
        app.handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "file-call".to_string(),
            tool_name: tool_name.to_string(),
            arguments: args.clone(),
        })
        .unwrap();
        app.handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "file-call".to_string(),
            result: ToolResult {
                success: true,
                result: serde_json::json!({"page_epoch":17,"active_tab_id":"a"}).to_string(),
            },
        })
        .unwrap();
        let displayed = &app.chat.current_tool_calls[0];
        for private in ["private-upload", "private.txt", "cHJpdmF0"] {
            assert!(!format!("{displayed:?}").contains(private));
        }
    }
}

#[test]
fn browser_file_input_pending_modal_offers_usable_one_shot_choices() {
    use ratatui::{backend::TestBackend, Terminal};

    let mut request = sample_permission_request(
        "file-chat",
        "file-call",
        vec![
            PermissionDecisionKind::AllowOnce,
            PermissionDecisionKind::DenyOnce,
        ],
    );
    request.tool_name = "browser".to_string();
    request.permission_type = PermissionType::BrowserInteraction;
    request.resource = "[redacted]".to_string();
    request.operation_summary = "Set one in-memory browser file input".to_string();
    request.suggested_matchers.clear();
    let pending = PendingQuestion {
        has_pending_question: true,
        question: "Approve in-memory browser file input?".to_string(),
        tool_call_id: Some("file-call".to_string()),
        tool_name: Some("browser".to_string()),
        interaction_kind: Some(PendingInteractionKind::Permission),
        permission_request: Some(request),
        tool_arguments: Some(serde_json::json!({
            "action":"set_file_input","file":"[redacted]"
        })),
        ..PendingQuestion::default()
    };
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("file-chat".to_string());
    app.pending_question = Some(ActiveQuestion::from_pending(
        "file:approval".to_string(),
        "file-chat".to_string(),
        &pending,
        String::new(),
    ));
    let ActiveQuestionKind::Permission(permission) = &app.pending_question.as_ref().unwrap().kind
    else {
        panic!("typed file permission")
    };
    assert!(permission.request.suggested_matchers.is_empty());
    let choice = build_permission_decision(
        &permission.request,
        PermissionDecisionKind::AllowOnce,
        None,
        false,
    )
    .unwrap();
    assert_eq!(choice.request_id, "file-call");
    assert_eq!(choice.decision, PermissionDecisionKind::AllowOnce);
    assert_eq!(choice.matcher_id, None);
    let mut terminal = Terminal::new(TestBackend::new(100, 25)).unwrap();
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
    assert!(rendered.contains("Allow once"), "{rendered}");
    assert!(rendered.contains("Deny once"), "{rendered}");
    assert!(!rendered.contains("Allow for session"), "{rendered}");
    assert!(!rendered.contains("Allow globally"), "{rendered}");
    assert!(!rendered.contains("private"), "{rendered}");
}

#[test]
fn browser_download_pending_modal_offers_only_usable_one_shot_choices() {
    use ratatui::{backend::TestBackend, Terminal};

    let mut request = sample_permission_request(
        "download-chat",
        "download-call",
        vec![
            PermissionDecisionKind::AllowOnce,
            PermissionDecisionKind::DenyOnce,
        ],
    );
    request.tool_name = "private-namespace::browser".to_string();
    request.permission_type = PermissionType::BrowserInteraction;
    request.resource = "[redacted]".to_string();
    request.operation_summary = "Download from selected browser element".to_string();
    request.suggested_matchers.clear();
    let pending = PendingQuestion {
        has_pending_question: true,
        question: "Approve browser download?".to_string(),
        tool_call_id: Some("download-call".to_string()),
        tool_name: Some("private-namespace::browser".to_string()),
        interaction_kind: Some(PendingInteractionKind::Permission),
        permission_request: Some(request),
        tool_arguments: Some(serde_json::json!({"action":"download","expected_epoch":17})),
        ..PendingQuestion::default()
    };
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("download-chat".to_string());
    app.pending_question = Some(ActiveQuestion::from_pending(
        "download:approval".to_string(),
        "download-chat".to_string(),
        &pending,
        String::new(),
    ));
    let ActiveQuestionKind::Permission(permission) = &app.pending_question.as_ref().unwrap().kind
    else {
        panic!("typed browser download permission")
    };
    assert_eq!(
        app.pending_question.as_ref().unwrap().tool_name.as_deref(),
        Some("browser")
    );
    assert_eq!(permission.request.tool_name, "browser");
    assert!(permission.request.suggested_matchers.is_empty());
    let choice = build_permission_decision(
        &permission.request,
        PermissionDecisionKind::AllowOnce,
        None,
        false,
    )
    .unwrap();
    assert_eq!(choice.request_id, "download-call");
    assert_eq!(choice.matcher_id, None);
    let mut terminal = Terminal::new(TestBackend::new(100, 25)).unwrap();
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
    assert!(rendered.contains("Allow once"), "{rendered}");
    assert!(rendered.contains("Deny once"), "{rendered}");
    assert!(!rendered.contains("Allow for session"), "{rendered}");
    assert!(!rendered.contains("Allow globally"), "{rendered}");
    assert!(!rendered.contains("private-namespace"), "{rendered}");
}

#[test]
fn native_select_result_without_tool_start_or_valid_json_hides_values() {
    let private_value = "private-option-value";
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "dropped-select-start".to_string(),
        result: ToolResult {
            success: true,
            result: serde_json::json!({"selected_values":[private_value]}).to_string(),
        },
    })
    .unwrap();
    let displayed = &app.chat.current_tool_calls[0];
    assert_eq!(
        displayed.result.as_deref(),
        Some("Browser options selected")
    );
    assert!(!format!("{displayed:?}").contains(private_value));

    let malformed = format!("{{\"selected_values\":[\"{private_value}\"");
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "dropped-malformed-select-start".to_string(),
        result: ToolResult {
            success: false,
            result: malformed.clone(),
        },
    })
    .unwrap();
    let displayed = &app.chat.current_tool_calls[1];
    assert_eq!(
        displayed.error.as_deref(),
        Some("Browser result unavailable")
    );
    assert!(!format!("{displayed:?}").contains(private_value));

    for tool_name in ["browser", "default::browser"] {
        assert_eq!(
            tool_complete_result_for_display(tool_name, &malformed, false),
            "Browser result unavailable"
        );
        assert_eq!(
            tool_complete_result_for_display("unknown", &malformed, true),
            "Browser result unavailable"
        );
    }
    let snapshot = "page_epoch: 17\n- paragraph '{\"selected_values\":[\"red\"]}'";
    assert_eq!(
        tool_complete_result_for_display("default::browser", snapshot, false),
        snapshot
    );
}

#[test]
fn browser_eval_approval_hides_fingerprint_in_modal_and_child_inspectors() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let resource = "browser_eval:17:private-fingerprint";
    let mut app = app_with_permission(vec![PermissionDecisionKind::AllowOnce]);
    let ActiveQuestionKind::Permission(permission) =
        &mut app.pending_question.as_mut().unwrap().kind
    else {
        panic!("typed permission")
    };
    permission.request.tool_name = "browser_eval".to_string();
    permission.request.permission_type = PermissionType::BrowserInteraction;
    permission.request.resource = resource.to_string();
    permission.request.suggested_matchers[0].value = resource.to_string();
    permission.tool_arguments_preview =
        "{\"code\":\"[redacted]\",\"expected_url\":\"[redacted]\"}".to_string();
    assert_eq!(permission.display_resource(), "<redacted>");
    assert!(!permission.inspector_text().contains("private-fingerprint"));
    permission.inspect_target = Some(PermissionInspectTarget::Matcher {
        decision: PermissionDecisionKind::AllowSession,
        matcher_index: 0,
    });
    assert!(!permission.inspector_text().contains("private-fingerprint"));
    permission.inspect_target = Some(PermissionInspectTarget::Request);
    let mut terminal = Terminal::new(TestBackend::new(100, 32)).unwrap();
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
    assert!(!rendered.contains("private-fingerprint"));

    let child = ChildApprovalQuestion {
        parent_session_id: "parent".to_string(),
        child_session_id: "child".to_string(),
        child_attempt: 0,
        request_id: "child-request".to_string(),
        version: 1,
        tool_name: "browser_eval".to_string(),
        permission: "browser_interaction".to_string(),
        resource: resource.to_string(),
        exact_reviewed: false,
    };
    assert_eq!(child.display_resource(), "<redacted>");
    assert!(!child.inspector_text().contains("private-fingerprint"));
}

#[test]
fn browser_eval_pending_modal_and_inspector_project_raw_arguments() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let code = "document.querySelector('#private-code').value";
    let url = "https://example.com/account?token=private-query";
    for tool_name in ["browser_eval", "default::browser_eval"] {
        let mut request = sample_permission_request(
            "permission-session",
            "eval-call",
            vec![PermissionDecisionKind::AllowOnce],
        );
        request.tool_name = tool_name.to_string();
        request.permission_type = PermissionType::BrowserInteraction;
        request.resource = "browser_eval:17:private-fingerprint".to_string();
        request.operation_summary = format!("Execute {code} on {url}");
        request.suggested_matchers[0].value = request.resource.clone();
        let pending = PendingQuestion {
            has_pending_question: true,
            question: format!("Approve {code} on {url}?"),
            tool_call_id: Some("eval-call".to_string()),
            tool_name: Some(tool_name.to_string()),
            interaction_kind: Some(PendingInteractionKind::Permission),
            permission_request: Some(request),
            tool_arguments: Some(serde_json::json!({
                "code":code,
                "expected_url":url,
                "expected_epoch":17,
            })),
            ..PendingQuestion::default()
        };
        let original_arguments = pending.tool_arguments.clone();
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.session_id = Some("permission-session".to_string());
        app.pending_question = Some(ActiveQuestion::from_pending(
            "test:eval-approval".to_string(),
            "permission-session".to_string(),
            &pending,
            String::new(),
        ));
        let question = app.pending_question.as_ref().unwrap();
        assert_eq!(question.question, "Allow browser page JavaScript?");
        let ActiveQuestionKind::Permission(permission) = &question.kind else {
            panic!("typed permission")
        };
        assert_eq!(
            permission.tool_arguments_preview,
            serde_json::json!({"tool":"browser_eval","source":"[redacted]"}).to_string()
        );
        assert_eq!(
            permission.display_operation_summary(),
            "Run browser page JavaScript"
        );
        let inspector = permission.inspector_text();
        let mut terminal = Terminal::new(TestBackend::new(100, 32)).unwrap();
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
        for private in [code, url, "private-fingerprint", "private-query"] {
            assert!(!inspector.contains(private));
            assert!(!rendered.contains(private));
        }
        assert_eq!(pending.tool_arguments, original_arguments);
        assert_eq!(
            pending.permission_request.as_ref().unwrap().resource,
            "browser_eval:17:private-fingerprint"
        );
    }
}

#[test]
fn browser_eval_clarification_event_hides_resource_before_pending_refresh() {
    for tool_name in ["browser_eval", "default::browser_eval"] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.session_id = Some("eval-clarification".to_string());
        app.chat.streaming = true;
        app.handle_sse_event(AgentEvent::NeedClarification {
            question: "Approve browser_eval:17:private-fingerprint?".to_string(),
            options: Some(vec!["private-option".to_string()]),
            tool_call_id: Some("eval-call".to_string()),
            tool_name: Some(tool_name.to_string()),
            allow_custom: true,
            source: Some("pause_tool".to_string()),
        })
        .unwrap();
        let question = app.pending_question.as_ref().expect("pre-hydration modal");
        assert!(question.identity_syncing);
        assert_eq!(question.question, "Allow browser page JavaScript?");
        assert!(question.options.is_empty());
        assert!(!question.allow_custom);
        for private in ["private-fingerprint", "private-option"] {
            assert!(!format!(
                "{}{:?}{}",
                question.question, app.notifications, app.status_message
            )
            .contains(private));
        }
    }
}

#[test]
fn browser_eval_live_tool_events_hide_code_url_and_page_result() {
    let code = "document.querySelector('#password').value";
    let url = "https://example.com/account?token=private-query";
    let page_value = "private-page-value";
    let args = serde_json::json!({
        "code":code,
        "expected_url":url,
        "expected_epoch":17,
    });
    let result = serde_json::json!({
        "page_epoch":17,
        "active_tab_id":"tab-1",
        "url":url,
        "value":page_value,
    })
    .to_string();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "eval-call".to_string(),
        tool_name: "browser_eval".to_string(),
        arguments: args.clone(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "eval-call".to_string(),
        result: ToolResult {
            success: true,
            result: result.clone(),
        },
    })
    .unwrap();
    let displayed = &app.chat.current_tool_calls[0];
    assert_eq!(
        displayed.result.as_deref(),
        Some("Browser page JavaScript result hidden")
    );
    for private in [code, "private-query", page_value] {
        assert!(!format!("{displayed:?}").contains(private));
    }

    let mut dropped_start = App::new(BambooClient::new("http://127.0.0.1:0"));
    dropped_start.chat.streaming = true;
    dropped_start
        .handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "eval-call".to_string(),
            result: ToolResult {
                success: true,
                result: result.clone(),
            },
        })
        .unwrap();
    let fallback = &dropped_start.chat.current_tool_calls[0];
    assert_eq!(fallback.result.as_deref(), Some("Tool result hidden"));
    assert!(!format!("{fallback:?}").contains(page_value));

    let mut error_app = App::new(BambooClient::new("http://127.0.0.1:0"));
    error_app.chat.streaming = true;
    error_app
        .handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "eval-error".to_string(),
            tool_name: "browser_eval".to_string(),
            arguments: args.clone(),
        })
        .unwrap();
    error_app
        .handle_sse_event(AgentEvent::ToolLifecycle {
            tool_call_id: "eval-error".to_string(),
            tool_name: "browser_eval".to_string(),
            phase: "error".to_string(),
            elapsed_ms: Some(7),
            is_mutating: true,
            auto_approved: false,
            summary: Some(code.to_string()),
            error: Some(page_value.to_string()),
        })
        .unwrap();
    error_app
        .handle_sse_event(AgentEvent::ToolError {
            tool_call_id: "eval-error".to_string(),
            error: page_value.to_string(),
        })
        .unwrap();
    let error_display = &error_app.chat.current_tool_calls[0];
    assert_eq!(
        error_display.error.as_deref(),
        Some("Browser page JavaScript failed")
    );
    assert!(!format!("{error_display:?}").contains(page_value));
    assert!(!format!("{:?}", error_app.notifications).contains(page_value));
    assert!(!format!("{:?}", error_app.notifications).contains(code));
    assert_eq!(args["code"], code);
    assert!(result.contains(page_value));
}

#[test]
fn browser_eval_tool_tokens_never_enter_rendered_output() {
    for tool_name in ["browser_eval", "default::browser_eval"] {
        for token_before_start in [false, true] {
            let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
            app.chat.streaming = true;
            let prestart = "private page token before start";
            if token_before_start {
                app.handle_sse_event(AgentEvent::ToolToken {
                    tool_call_id: "eval-token".to_string(),
                    content: prestart.to_string(),
                })
                .unwrap();
                assert!(app.chat.current_tool_calls[0].display_output().is_empty());
                assert!(!format!("{:?}", app.chat.current_tool_calls).contains(prestart));
            }
            app.handle_sse_event(AgentEvent::ToolStart {
                tool_call_id: "eval-token".to_string(),
                tool_name: tool_name.to_string(),
                arguments: serde_json::json!({
                    "code":"document.body.innerText",
                    "expected_url":"https://example.com/?secret=private-query"
                }),
            })
            .unwrap();
            app.handle_sse_event(AgentEvent::ToolToken {
                tool_call_id: "eval-token".to_string(),
                content: "private page token after start".to_string(),
            })
            .unwrap();
            app.handle_sse_event(AgentEvent::ToolError {
                tool_call_id: "eval-token".to_string(),
                error: "private page error".to_string(),
            })
            .unwrap();
            let tool = &app.chat.current_tool_calls[0];
            assert!(tool.stream_output.is_empty());
            assert_eq!(
                tool.error.as_deref(),
                Some("Browser page JavaScript failed")
            );
            let displayed = format!("{tool:?}{:?}", app.notifications);
            for private in [
                prestart,
                "private page token after start",
                "private page error",
                "private-query",
            ] {
                assert!(!displayed.contains(private));
            }
            assert!(app.chat.unclassified_tool_tokens.is_empty());
        }

        let mut replay = App::new(BambooClient::new("http://127.0.0.1:0"));
        let mut pending = asst_msg("");
        pending.tool_calls.push(ToolCallDisplay {
            id: "replay-token".to_string(),
            tool_name: tool_name.to_string(),
            arguments: "[redacted]".to_string(),
            result: None,
            stream_output: String::new(),
            error: None,
            phase: "pending".to_string(),
        });
        replay.chat.messages.push(pending);
        replay.chat.prepare_replay_reconciliation();
        replay.chat.streaming = true;
        replay
            .handle_sse_event(AgentEvent::ToolToken {
                tool_call_id: "replay-token".to_string(),
                content: "private replay page token".to_string(),
            })
            .unwrap();
        assert!(replay.chat.current_tool_calls.is_empty());
        assert!(replay.chat.messages[0].tool_calls[0]
            .stream_output
            .is_empty());
    }

    let mut ordinary = App::new(BambooClient::new("http://127.0.0.1:0"));
    ordinary.chat.streaming = true;
    ordinary
        .handle_sse_event(AgentEvent::ToolToken {
            tool_call_id: "read-token".to_string(),
            content: "before".to_string(),
        })
        .unwrap();
    assert!(ordinary.chat.current_tool_calls[0]
        .display_output()
        .is_empty());
    ordinary
        .handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "read-token".to_string(),
            tool_name: "Read".to_string(),
            arguments: serde_json::json!({}),
        })
        .unwrap();
    ordinary
        .handle_sse_event(AgentEvent::ToolToken {
            tool_call_id: "read-token".to_string(),
            content: "after".to_string(),
        })
        .unwrap();
    assert_eq!(
        ordinary.chat.current_tool_calls[0].stream_output,
        "beforeafter"
    );
}

#[test]
fn namespaced_browser_eval_hides_live_result_error_and_approval_resource() {
    let tool_name = "default::browser_eval";
    let args = serde_json::json!({
        "code":"private page source",
        "expected_url":"https://example.com/?token=private-query",
        "expected_epoch":17,
    });
    let result = serde_json::json!({
        "page_epoch":17,
        "active_tab_id":"tab-1",
        "url":args["expected_url"],
        "value":"private-page-value",
    })
    .to_string();
    assert_eq!(
        tool_arguments_for_display("DEFAULT::BROWSER_EVAL", &args.to_string()),
        serde_json::json!({"tool":"browser_eval","source":"[redacted]"}).to_string()
    );
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "eval-call".to_string(),
        tool_name: tool_name.to_string(),
        arguments: args.clone(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "eval-call".to_string(),
        result: ToolResult {
            success: true,
            result: result.clone(),
        },
    })
    .unwrap();
    let displayed = &app.chat.current_tool_calls[0];
    assert_eq!(
        displayed.result.as_deref(),
        Some("Browser page JavaScript result hidden")
    );
    for private in ["private page source", "private-query", "private-page-value"] {
        assert!(!format!("{displayed:?}").contains(private));
    }

    let mut failed = App::new(BambooClient::new("http://127.0.0.1:0"));
    failed.chat.streaming = true;
    failed
        .handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "eval-error".to_string(),
            tool_name: tool_name.to_string(),
            arguments: args,
        })
        .unwrap();
    failed
        .handle_sse_event(AgentEvent::ToolLifecycle {
            tool_call_id: "eval-error".to_string(),
            tool_name: tool_name.to_string(),
            phase: "error".to_string(),
            elapsed_ms: Some(1),
            is_mutating: true,
            auto_approved: false,
            summary: Some("private page source".to_string()),
            error: Some("private-page-value".to_string()),
        })
        .unwrap();
    failed
        .handle_sse_event(AgentEvent::ToolError {
            tool_call_id: "eval-error".to_string(),
            error: "private-page-value".to_string(),
        })
        .unwrap();
    assert_eq!(
        failed.chat.current_tool_calls[0].error.as_deref(),
        Some("Browser page JavaScript failed")
    );
    assert!(!format!("{:?}", failed.notifications).contains("private-page-value"));

    let mut permission_app = app_with_permission(vec![PermissionDecisionKind::AllowOnce]);
    let ActiveQuestionKind::Permission(permission) =
        &mut permission_app.pending_question.as_mut().unwrap().kind
    else {
        panic!("typed permission")
    };
    permission.request.tool_name = tool_name.to_string();
    permission.request.permission_type = PermissionType::BrowserInteraction;
    permission.request.resource = "browser_eval:17:private-fingerprint".to_string();
    permission.request.suggested_matchers[0].value = permission.request.resource.clone();
    permission.tool_arguments_preview = "[redacted]".to_string();
    assert_eq!(permission.display_resource(), "<redacted>");
    assert!(!permission.inspector_text().contains("private-fingerprint"));
    let child = ChildApprovalQuestion {
        parent_session_id: "parent".to_string(),
        child_session_id: "child".to_string(),
        child_attempt: 0,
        request_id: "child-request".to_string(),
        version: 1,
        tool_name: tool_name.to_string(),
        permission: "browser_interaction".to_string(),
        resource: "browser_eval:17:private-fingerprint".to_string(),
        exact_reviewed: false,
    };
    assert_eq!(child.display_resource(), "<redacted>");
    assert!(!child.inspector_text().contains("private-fingerprint"));
}

#[test]
fn replayed_browser_eval_terminal_errors_hide_payload_without_live_identity() {
    let private_error = "private-page-value from source";
    for tool_name in ["browser_eval", "default::browser_eval"] {
        for complete_event in [false, true] {
            let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
            let mut message = asst_msg("");
            message.tool_calls.push(ToolCallDisplay {
                id: "eval-replay-call".to_string(),
                tool_name: tool_name.to_string(),
                arguments: "[redacted]".to_string(),
                result: None,
                stream_output: String::new(),
                error: None,
                phase: "pending".to_string(),
            });
            app.chat.messages.push(message);
            app.chat.prepare_replay_reconciliation();
            app.chat.run_status.restore_summary(false, true, None);
            app.chat.streaming = true;
            if complete_event {
                app.handle_sse_event(AgentEvent::ToolComplete {
                    tool_call_id: "eval-replay-call".to_string(),
                    result: ToolResult {
                        success: false,
                        result: private_error.to_string(),
                    },
                })
                .unwrap();
            } else {
                app.handle_sse_event(AgentEvent::ToolError {
                    tool_call_id: "eval-replay-call".to_string(),
                    error: private_error.to_string(),
                })
                .unwrap();
            }
            let displayed = &app.chat.messages[0].tool_calls[0];
            assert_eq!(displayed.error.as_deref(), Some("Tool failed"));
            assert!(!format!("{displayed:?}{:?}", app.notifications).contains(private_error));
        }
    }

    let mut unknown = App::new(BambooClient::new("http://127.0.0.1:0"));
    unknown.chat.run_status.restore_summary(false, true, None);
    unknown
        .handle_sse_event(AgentEvent::ToolError {
            tool_call_id: "missing-start".to_string(),
            error: private_error.to_string(),
        })
        .unwrap();
    assert_eq!(
        unknown.chat.current_tool_calls[0].error.as_deref(),
        Some("Tool failed")
    );
    assert!(!format!("{:?}", unknown.notifications).contains(private_error));
}

#[test]
fn first_progress_after_attach_retires_unfinished_replay_identity() {
    for success in [false, true] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.session_id = Some("resumed-session".to_string());
        let mut old = asst_msg("");
        old.tool_calls.push(ToolCallDisplay {
            id: "reused-id".to_string(),
            tool_name: "Read".to_string(),
            arguments: "{}".to_string(),
            result: None,
            stream_output: String::new(),
            error: None,
            phase: "pending".to_string(),
        });
        app.chat.messages.push(old);
        app.chat.prepare_replay_reconciliation();
        app.chat.streaming = true;
        assert!(app.chat.replay_tool_ids.contains("reused-id"));
        // Attach can miss the earlier round marker. Its first progress
        // event may already identify a successor round with a reused id.
        app.handle_sse_event(AgentEvent::RunnerProgress {
            session_id: "resumed-session".to_string(),
            round_count: 4,
        })
        .unwrap();
        assert!(!app.chat.replay_tool_ids.contains("reused-id"));
        app.handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "reused-id".to_string(),
            result: ToolResult {
                success,
                result: "private browser_eval page bytes".to_string(),
            },
        })
        .unwrap();
        assert_eq!(app.chat.messages[0].tool_calls[0].phase, "pending");
        let latest = &app.chat.current_tool_calls[0];
        assert_eq!(latest.tool_name, "unknown");
        assert_eq!(
            latest.result.as_deref().or(latest.error.as_deref()),
            Some(if success {
                "Tool result hidden"
            } else {
                "Tool failed"
            })
        );
        assert!(!format!("{latest:?}{:?}", app.notifications)
            .contains("private browser_eval page bytes"));
    }
}

#[tokio::test]
async fn replayed_browser_eval_reused_id_hides_terminal_error_without_live_identity() {
    let private_error = "private-page-value from source";
    for tool_name in ["browser_eval", "default::browser_eval"] {
        for complete_event in [false, true] {
            let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
            let session_id = "replayed-eval-session";
            app.chat.session_id = Some(session_id.to_string());
            let mut old = asst_msg("");
            old.tool_calls.push(ToolCallDisplay {
                id: "reused-id".to_string(),
                tool_name: "Read".to_string(),
                arguments: "{}".to_string(),
                result: None,
                stream_output: String::new(),
                error: Some(private_error.to_string()),
                phase: "error".to_string(),
            });
            let mut user = asst_msg("new turn");
            user.role = MessageRole::User;
            let mut pending = asst_msg("");
            pending.tool_calls.push(ToolCallDisplay {
                id: "reused-id".to_string(),
                tool_name: tool_name.to_string(),
                arguments: "[redacted]".to_string(),
                result: None,
                stream_output: String::new(),
                error: None,
                phase: "pending".to_string(),
            });
            app.chat
                .run_status
                .tool_started("reused-id".to_string(), "Read".to_string());
            app.chat.run_status.tool_finished(
                "reused-id".to_string(),
                false,
                Some(private_error.to_string()),
            );
            app.opening_session_id = Some(session_id.to_string());
            app.handle_event(AppEvent::SessionOpened {
                session_id: session_id.to_string(),
                epoch: 0,
                result: Ok(OpenedSession {
                    parent_session_id: None,
                    is_running: true,
                    ..opened(vec![old, user, pending])
                }),
            })
            .await
            .unwrap();
            assert!(app.chat.current_tool_calls.is_empty());
            assert_eq!(app.chat.run_status.tools[0].name, "Read");
            assert!(app.chat.replay_tool_ids.contains("reused-id"));

            if complete_event {
                app.handle_sse_event(AgentEvent::ToolComplete {
                    tool_call_id: "reused-id".to_string(),
                    result: ToolResult {
                        success: false,
                        result: private_error.to_string(),
                    },
                })
                .unwrap();
            } else {
                app.handle_sse_event(AgentEvent::ToolError {
                    tool_call_id: "reused-id".to_string(),
                    error: private_error.to_string(),
                })
                .unwrap();
            }
            let displayed = &app.chat.messages[2].tool_calls[0];
            assert_eq!(displayed.error.as_deref(), Some("Tool failed"));
            assert_eq!(
                app.chat.messages[0].tool_calls[0].error.as_deref(),
                Some(private_error)
            );
            assert!(!format!("{displayed:?}{:?}", app.notifications).contains(private_error));
        }
    }
}

#[test]
fn ordinary_tool_lifecycle_error_keeps_detail_for_terminal_event() {
    for tool_name in ["Read", "Bash"] {
        for (lifecycle_error, final_error) in [
            ("ordinary error detail", "ordinary error detail"),
            (
                "hook deny detail",
                "Tool execution denied by hook: hook deny detail",
            ),
        ] {
            for complete_event in [false, true] {
                let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
                app.chat.streaming = true;
                app.handle_sse_event(AgentEvent::ToolStart {
                    tool_call_id: "ordinary-call".to_string(),
                    tool_name: tool_name.to_string(),
                    arguments: serde_json::json!({}),
                })
                .unwrap();
                app.handle_sse_event(AgentEvent::ToolLifecycle {
                    tool_call_id: "ordinary-call".to_string(),
                    tool_name: tool_name.to_string(),
                    phase: "error".to_string(),
                    elapsed_ms: Some(1),
                    is_mutating: false,
                    auto_approved: false,
                    summary: None,
                    error: Some(lifecycle_error.to_string()),
                })
                .unwrap();
                if complete_event {
                    app.handle_sse_event(AgentEvent::ToolComplete {
                        tool_call_id: "ordinary-call".to_string(),
                        result: ToolResult {
                            success: false,
                            result: final_error.to_string(),
                        },
                    })
                    .unwrap();
                } else {
                    app.handle_sse_event(AgentEvent::ToolError {
                        tool_call_id: "ordinary-call".to_string(),
                        error: final_error.to_string(),
                    })
                    .unwrap();
                }
                assert_eq!(
                    app.chat.current_tool_calls[0].error.as_deref(),
                    Some(lifecycle_error)
                );
                assert_eq!(app.chat.current_tool_calls[0].tool_name, tool_name);
            }
        }
    }
}

#[test]
fn terminal_read_card_keeps_projected_error_on_unmatched_reused_event() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "reused-id".to_string(),
        tool_name: "Read".to_string(),
        arguments: serde_json::json!({}),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolLifecycle {
        tool_call_id: "reused-id".to_string(),
        tool_name: "Read".to_string(),
        phase: "error".to_string(),
        elapsed_ms: None,
        is_mutating: false,
        auto_approved: false,
        summary: None,
        error: Some("old read error".to_string()),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolError {
        tool_call_id: "reused-id".to_string(),
        error: "private eval page error".to_string(),
    })
    .unwrap();
    assert_eq!(
        app.chat.current_tool_calls[0].error.as_deref(),
        Some("old read error")
    );
    assert!(!format!("{:?}", app.notifications).contains("private eval page error"));
}

#[test]
fn terminal_read_card_does_not_reemit_equal_error_from_dropped_start() {
    for complete_event in [false, true] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.chat.streaming = true;
        let detail = "same text as a later private page error";
        app.handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "reused-id".to_string(),
            tool_name: "Read".to_string(),
            arguments: serde_json::json!({}),
        })
        .unwrap();
        app.handle_sse_event(AgentEvent::ToolLifecycle {
            tool_call_id: "reused-id".to_string(),
            tool_name: "Read".to_string(),
            phase: "error".to_string(),
            elapsed_ms: None,
            is_mutating: false,
            auto_approved: false,
            summary: None,
            error: Some(detail.to_string()),
        })
        .unwrap();
        let prior_activity_count = app.notifications.len();
        // The next browser_eval ToolStart was dropped and the provider
        // reused the ID. Its raw error is equal to the old Read error, so
        // text equality cannot establish the new tool's identity.
        if complete_event {
            app.handle_sse_event(AgentEvent::ToolComplete {
                tool_call_id: "reused-id".to_string(),
                result: ToolResult {
                    success: false,
                    result: detail.to_string(),
                },
            })
            .unwrap();
        } else {
            app.handle_sse_event(AgentEvent::ToolError {
                tool_call_id: "reused-id".to_string(),
                error: detail.to_string(),
            })
            .unwrap();
        }
        assert_eq!(app.notifications.len(), prior_activity_count);
        assert_eq!(app.chat.current_tool_calls[0].tool_name, "Read");
        assert_eq!(
            app.chat.current_tool_calls[0].error.as_deref(),
            Some(detail)
        );
    }
}

#[test]
fn stale_run_status_does_not_expose_identityless_success_result() {
    let url = "https://example.com/account?token=private-query";
    let valid = serde_json::json!({
        "page_epoch":17,
        "active_tab_id":"tab-1",
        "url":url,
        "value":"private-page-value",
    })
    .to_string();
    let malformed = format!(
            "{{\"active_tab_id\":\"tab-1\",\"page_epoch\":17,\"url\":\"{url}\",\"value\":\"private-page-value\""
        );
    for raw in [valid, malformed] {
        for old_card in [false, true] {
            let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
            app.chat.streaming = true;
            app.chat
                .run_status
                .tool_started("reused-id".to_string(), "Read".to_string());
            app.chat
                .run_status
                .tool_finished("reused-id".to_string(), true, None);
            if old_card {
                app.chat.current_tool_calls.push(ToolCallDisplay {
                    id: "reused-id".to_string(),
                    tool_name: "Read".to_string(),
                    arguments: "{}".to_string(),
                    result: Some("old result".to_string()),
                    stream_output: String::new(),
                    error: None,
                    phase: "complete".to_string(),
                });
            }
            // The next browser_eval ToolStart (bare or namespaced) is absent.
            // The stale Read ID in run_status cannot establish current identity.
            app.handle_sse_event(AgentEvent::ToolComplete {
                tool_call_id: "reused-id".to_string(),
                result: ToolResult {
                    success: true,
                    result: raw.clone(),
                },
            })
            .unwrap();
            let displayed = &app.chat.current_tool_calls[0];
            assert_eq!(
                displayed.result.as_deref(),
                Some(if old_card {
                    "old result"
                } else {
                    "Tool result hidden"
                })
            );
            assert_eq!(displayed.phase, "complete");
            assert!(!format!("{displayed:?}{:?}", app.notifications).contains("private-query"));
            assert!(!format!("{displayed:?}{:?}", app.notifications).contains("private-page-value"));
        }
    }

    let mut ordinary = App::new(BambooClient::new("http://127.0.0.1:0"));
    ordinary.chat.streaming = true;
    ordinary
        .handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "active-read".to_string(),
            tool_name: "Read".to_string(),
            arguments: serde_json::json!({}),
        })
        .unwrap();
    ordinary
        .handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "active-read".to_string(),
            result: ToolResult {
                success: true,
                result: "ordinary result".to_string(),
            },
        })
        .unwrap();
    assert_eq!(
        ordinary.chat.current_tool_calls[0].result.as_deref(),
        Some("ordinary result")
    );
}

#[test]
fn unfinished_prior_round_tool_cannot_identify_reused_terminal_payload() {
    for token_boundary in [false, true] {
        for success in [false, true] {
            for complete_event in [false, true] {
                if !complete_event && success {
                    continue;
                }
                let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
                app.chat.streaming = true;
                app.chat.session_id = Some("same-session".to_string());
                if !token_boundary {
                    app.handle_sse_event(AgentEvent::RunnerProgress {
                        session_id: "same-session".to_string(),
                        round_count: 0,
                    })
                    .unwrap();
                }
                app.handle_sse_event(AgentEvent::ToolStart {
                    tool_call_id: "reused-id".to_string(),
                    tool_name: "Read".to_string(),
                    arguments: serde_json::json!({}),
                })
                .unwrap();
                // The old Read terminal event was lost. The next round may
                // emit a model token or only RunnerProgress before the new
                // browser_eval ToolStart is also lost.
                if token_boundary {
                    app.handle_sse_event(AgentEvent::Token {
                        content: "next round".to_string(),
                    })
                    .unwrap();
                } else {
                    app.handle_sse_event(AgentEvent::RunnerProgress {
                        session_id: "same-session".to_string(),
                        round_count: 1,
                    })
                    .unwrap();
                }
                assert!(app.chat.live_tool_names.is_empty());
                assert_eq!(app.chat.run_status.tools[0].name, "Read");
                let private_payload = "private browser_eval page result and URL query";
                if complete_event {
                    app.handle_sse_event(AgentEvent::ToolComplete {
                        tool_call_id: "reused-id".to_string(),
                        result: ToolResult {
                            success,
                            result: private_payload.to_string(),
                        },
                    })
                    .unwrap();
                } else {
                    app.handle_sse_event(AgentEvent::ToolError {
                        tool_call_id: "reused-id".to_string(),
                        error: private_payload.to_string(),
                    })
                    .unwrap();
                }
                let displayed = &app.chat.current_tool_calls[0];
                assert_eq!(
                    displayed.result.as_deref().or(displayed.error.as_deref()),
                    Some(if success {
                        "Tool result hidden"
                    } else {
                        "Tool failed"
                    })
                );
                assert!(!format!("{displayed:?}{:?}", app.notifications).contains(private_payload));
            }
        }
    }
}

#[test]
fn interleaved_model_tokens_keep_verified_same_round_tool_identities() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.session_id = Some("same-session".to_string());
    // Bamboo emits RunnerProgress before each round on an ordered SSE
    // stream. Tokens within this observed round do not retire live tools.
    app.handle_sse_event(AgentEvent::RunnerProgress {
        session_id: "same-session".to_string(),
        round_count: 0,
    })
    .unwrap();
    for (id, name) in [("read", "Read"), ("shell", "Shell")] {
        app.handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: id.to_string(),
            tool_name: name.to_string(),
            arguments: serde_json::json!({}),
        })
        .unwrap();
    }
    app.handle_sse_event(AgentEvent::Token {
        content: "interleaved answer".to_string(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ReasoningToken {
        content: "interleaved reasoning".to_string(),
    })
    .unwrap();
    assert_eq!(app.chat.live_tool_names.len(), 2);
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "read".to_string(),
        result: ToolResult {
            success: true,
            result: "ordinary file contents".to_string(),
        },
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolError {
        tool_call_id: "shell".to_string(),
        error: "ordinary exit diagnostic".to_string(),
    })
    .unwrap();
    let read = app
        .chat
        .current_tool_calls
        .iter()
        .find(|tool| tool.id == "read")
        .unwrap();
    let shell = app
        .chat
        .current_tool_calls
        .iter()
        .find(|tool| tool.id == "shell")
        .unwrap();
    assert_eq!(read.result.as_deref(), Some("ordinary file contents"));
    assert_eq!(shell.error.as_deref(), Some("ordinary exit diagnostic"));
}

#[test]
fn reused_tool_id_uses_current_browser_eval_identity_for_errors() {
    let private_error = "private-page-value from source";
    for tool_name in ["browser_eval", "default::browser_eval"] {
        for complete_event in [false, true] {
            let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
            app.chat.streaming = true;
            app.chat.current_turn_id = Some("turn:first-round".to_string());
            app.handle_sse_event(AgentEvent::ToolStart {
                tool_call_id: "reused-id".to_string(),
                tool_name: "Read".to_string(),
                arguments: serde_json::json!({"path":"old"}),
            })
            .unwrap();
            app.handle_sse_event(AgentEvent::ToolComplete {
                tool_call_id: "reused-id".to_string(),
                result: ToolResult {
                    success: true,
                    result: "old result".to_string(),
                },
            })
            .unwrap();
            app.handle_sse_event(AgentEvent::ToolToken {
                tool_call_id: "reused-id".to_string(),
                content: "new partial".to_string(),
            })
            .unwrap();
            app.handle_sse_event(AgentEvent::ToolStart {
                tool_call_id: "reused-id".to_string(),
                tool_name: tool_name.to_string(),
                arguments: serde_json::json!({
                    "code":"document.title",
                    "expected_url":"https://example.com/?token=private-query",
                }),
            })
            .unwrap();
            assert_eq!(app.chat.current_tool_calls[0].tool_name, tool_name);
            if complete_event {
                app.handle_sse_event(AgentEvent::ToolComplete {
                    tool_call_id: "reused-id".to_string(),
                    result: ToolResult {
                        success: false,
                        result: private_error.to_string(),
                    },
                })
                .unwrap();
            } else {
                app.handle_sse_event(AgentEvent::ToolError {
                    tool_call_id: "reused-id".to_string(),
                    error: private_error.to_string(),
                })
                .unwrap();
            }
            let displayed = &app.chat.current_tool_calls[0];
            assert_eq!(
                displayed.error.as_deref(),
                Some("Browser page JavaScript failed")
            );
            assert!(!format!("{displayed:?}{:?}", app.notifications).contains(private_error));
            assert_eq!(
                app.chat.messages[0].tool_calls[0].result.as_deref(),
                Some("old result")
            );
        }
    }
}

#[test]
fn workspace_permission_without_registered_identity_is_not_submittable() {
    let mut app = app_with_permission(vec![PermissionDecisionKind::AllowWorkspace]);
    let ActiveQuestionKind::Permission(permission) =
        &mut app.pending_question.as_mut().unwrap().kind
    else {
        panic!("typed permission")
    };
    permission.request.workspace_path = None;

    app.handle_permission_question_action(Some(ActionId::Activate));
    app.handle_permission_question_action(Some(ActionId::InspectValue));
    let question = app.pending_question.as_ref().unwrap();
    let ActiveQuestionKind::Permission(permission) = &question.kind else {
        panic!("typed permission")
    };
    assert!(question.inspecting);
    assert!(permission
        .inspector_text()
        .contains("registered workspace: <unavailable>"));

    app.handle_permission_question_action(Some(ActionId::Cancel));
    app.handle_permission_question_action(Some(ActionId::Activate));
    let question = app.pending_question.as_ref().unwrap();
    assert!(!question.submitting);
    assert!(question
        .error
        .as_deref()
        .is_some_and(|error| error.contains("server-authoritative workspace")));
}

#[test]
fn every_non_global_remembered_scope_requires_exact_matcher_review() {
    for decision in [
        PermissionDecisionKind::AllowSession,
        PermissionDecisionKind::AllowWorkspace,
        PermissionDecisionKind::DenySession,
    ] {
        let mut app = app_with_permission(vec![decision]);
        let ActiveQuestionKind::Permission(permission) =
            &mut app.pending_question.as_mut().unwrap().kind
        else {
            panic!("typed permission")
        };
        permission.request.suggested_matchers[0].value =
            format!("{}-MATCHER-TAIL-642", "very-long-segment-".repeat(80));

        app.handle_permission_question_action(Some(ActionId::Activate));
        app.handle_permission_question_action(Some(ActionId::Activate));
        let question = app.pending_question.as_ref().unwrap();
        assert!(question.inspecting, "{decision:?} skipped exact inspector");
        assert!(
            !question.submitting,
            "{decision:?} submitted before inspection"
        );
        assert!(matches!(
            &question.kind,
            ActiveQuestionKind::Permission(PermissionQuestion {
                reviewed_matcher: None,
                ..
            })
        ));

        app.handle_permission_question_action(Some(ActionId::Cancel));
        assert!(matches!(
            &app.pending_question.as_ref().unwrap().kind,
            ActiveQuestionKind::Permission(PermissionQuestion {
                reviewed_matcher: Some((reviewed, 0)),
                ..
            }) if *reviewed == decision
        ));
    }
}

#[test]
fn typed_permission_narrow_render_shows_contract_and_only_allowed_decisions() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let app = app_with_permission(vec![
        PermissionDecisionKind::AllowOnce,
        PermissionDecisionKind::DenyOnce,
    ]);
    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    for expected in [
        "Typed permission decision",
        "Bash / execute_command",
        "Run the workspace tests",
        "cargo test --workspace",
        "high / configured always-ask rule",
        "mode/bypass/auto: default / false / false",
        "always-ask-tests",
        "Allow once",
        "Deny once",
        "Enter continue",
    ] {
        assert!(text.contains(expected), "missing {expected:?}: {text}");
    }
    assert!(
        !text.contains("Allow globally"),
        "offered a disallowed scope"
    );
    assert!(
        !text.contains("custom answer"),
        "permission UI became generic"
    );
}

#[test]
fn child_approval_narrow_render_keeps_origin_and_typed_choices_visible() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-session".to_string());
    app.handle_sse_event(AgentEvent::ChildApprovalChanged {
        parent_session_id: "parent-session".to_string(),
        child_session_id: "child-session".to_string(),
        child_attempt: 3,
        request_id: "child-request".to_string(),
        version: 5,
        status: "pending".to_string(),
        reason: None,
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: "/workspace/repo/src/lib.rs".to_string(),
        created_at: "2026-08-14T00:00:00Z".to_string(),
        resolved_at: None,
    })
    .unwrap();
    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    for expected in [
        "Child approval request",
        "parent-session",
        "child-session",
        "3 / 5",
        "child-request",
        "Write",
        "write_file",
        "/workspace/repo/src/lib.rs",
        "Approve child action",
        "Deny child action",
        "Enter REVIEW EXACT",
        "v inspect exact",
    ] {
        assert!(text.contains(expected), "missing {expected:?}: {text}");
    }
}

#[test]
fn child_approval_exact_inspector_is_required_and_scrollable_at_60x20() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-session".to_string());
    app.handle_sse_event(AgentEvent::ChildApprovalChanged {
        parent_session_id: "parent-session".to_string(),
        child_session_id: format!("child-{}-CHILD-ID-TAIL", "segment-".repeat(20)),
        child_attempt: 7,
        request_id: format!("request-{}-REQUEST-ID-TAIL", "segment-".repeat(20)),
        version: 11,
        status: "pending".to_string(),
        reason: None,
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: format!("/workspace/{}/RESOURCE-TAIL-642", "segment/".repeat(80)),
        created_at: "2026-08-14T00:00:00Z".to_string(),
        resolved_at: None,
    })
    .unwrap();

    app.handle_child_approval_action(Some(ActionId::Activate));
    let question = app.pending_question.as_ref().unwrap();
    assert!(
        question.inspecting,
        "approval must open exact inspector first"
    );
    assert!(!question.submitting);
    let ActiveQuestionKind::ChildApproval(child) = &question.kind else {
        panic!("child approval")
    };
    let exact = child.inspector_text();
    assert!(exact.contains("CHILD-ID-TAIL"));
    assert!(exact.contains("REQUEST-ID-TAIL"));
    assert!(exact.contains("RESOURCE-TAIL-642"));

    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    assert!(
        app.pending_question
            .as_ref()
            .unwrap()
            .inspect_max_scroll
            .get()
            > 0
    );
    app.handle_child_approval_action(Some(ActionId::JumpLast));
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(
        text.contains("RESOURCE-TAIL-642"),
        "tail was unreachable: {text}"
    );

    app.handle_child_approval_action(Some(ActionId::Cancel));
    let question = app.pending_question.as_ref().unwrap();
    assert!(!question.inspecting);
    assert!(matches!(
        &question.kind,
        ActiveQuestionKind::ChildApproval(ChildApprovalQuestion {
            exact_reviewed: true,
            ..
        })
    ));
}

#[tokio::test]
async fn typed_permission_without_a_recoverable_contract_fails_closed() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("permission-session".to_string());
    app.pending_question = Some(ActiveQuestion::from_pending(
        "test:permission-unavailable".to_string(),
        "permission-session".to_string(),
        &PendingQuestion {
            has_pending_question: true,
            question: "Approve this operation?".to_string(),
            options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
            allow_custom: true,
            tool_call_id: Some("permission-request".to_string()),
            tool_name: Some("Bash".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Permission),
            permission_request: None,
            tool_arguments: Some(serde_json::json!({"command": "git push"})),
            proposed_file_change: None,
            tool_arguments_truncated: false,
        },
        "never-submit".to_string(),
    ));

    let question = app.pending_question.as_ref().unwrap();
    assert!(matches!(
        question.kind,
        ActiveQuestionKind::PermissionUnavailable { .. }
    ));
    assert!(question.options.is_empty());
    assert!(!question.allow_custom);

    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.pending_question.is_some());
    assert!(!app.pending_question.as_ref().unwrap().submitting);
    assert!(app.status_message.contains("Retrying typed permission"));
}

#[tokio::test]
async fn missing_interaction_discriminator_never_downgrades_to_legacy_response() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("legacy-server-session".to_string());
    app.pending_question = Some(ActiveQuestion::from_pending(
        "test:unclassified-pending".to_string(),
        "legacy-server-session".to_string(),
        &PendingQuestion {
            has_pending_question: true,
            question: "Approve this?".to_string(),
            options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
            allow_custom: true,
            tool_call_id: Some("unclassified-request".to_string()),
            tool_name: Some("Bash".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: None,
            permission_request: None,
            tool_arguments: None,
            proposed_file_change: None,
            tool_arguments_truncated: false,
        },
        "Approve".to_string(),
    ));

    assert!(matches!(
        app.pending_question.as_ref().map(|question| &question.kind),
        Some(ActiveQuestionKind::PermissionUnavailable { .. })
    ));
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.answer_task.is_none());
    assert!(!app.pending_question.as_ref().unwrap().submitting);
}

#[tokio::test]
async fn child_requested_signal_is_non_actionable_until_snapshot_hydrates_generation() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-1".to_string());
    app.handle_sse_event(AgentEvent::ChildApprovalRequested {
        child_session_id: "child-1".to_string(),
        request_id: "request-1".to_string(),
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: "/workspace/child-1.txt".to_string(),
    })
    .unwrap();
    let ui_id = app.pending_question.as_ref().unwrap().ui_id.clone();
    assert!(app.pending_question.as_ref().unwrap().identity_syncing);

    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    assert!(!app.pending_question.as_ref().unwrap().submitting);
    let epoch = app.child_approval_snapshot_epoch;
    app.handle_event(AppEvent::ChildApprovalSnapshotLoaded {
        epoch,
        session_id: "parent-1".to_string(),
        result: Ok(child_snapshot(
            8,
            vec![child_record(
                "parent-1",
                "child-1",
                3,
                "request-1",
                5,
                ChildApprovalState::Pending,
            )],
        )),
    })
    .await
    .unwrap();

    let question = app.pending_question.as_ref().unwrap();
    assert_eq!(question.ui_id, ui_id);
    assert!(!question.identity_syncing);
    assert!(matches!(
        &question.kind,
        ActiveQuestionKind::ChildApproval(child)
            if child.child_attempt == 3 && child.version == 5
    ));
    let identity = question.identity();
    assert_eq!(identity.child_session_id.as_deref(), Some("child-1"));
    assert_eq!(identity.child_attempt, Some(3));
    assert_eq!(identity.child_version, Some(5));
}

#[tokio::test]
async fn legacy_changed_zero_identity_is_non_actionable_until_snapshot_hydrates_generation() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-1".to_string());
    app.handle_sse_event(AgentEvent::ChildApprovalChanged {
        parent_session_id: "parent-1".to_string(),
        child_session_id: "child-1".to_string(),
        child_attempt: 0,
        request_id: "request-1".to_string(),
        version: 0,
        status: "pending".to_string(),
        reason: None,
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: "/workspace/child-1.txt".to_string(),
        created_at: "2026-08-14T00:00:00Z".to_string(),
        resolved_at: None,
    })
    .unwrap();

    let ui_id = app.pending_question.as_ref().unwrap().ui_id.clone();
    assert!(app.pending_question.as_ref().unwrap().identity_syncing);
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.answer_task.is_none());
    assert!(!app.pending_question.as_ref().unwrap().submitting);

    let epoch = app.child_approval_snapshot_epoch;
    app.handle_event(AppEvent::ChildApprovalSnapshotLoaded {
        epoch,
        session_id: "parent-1".to_string(),
        result: Ok(child_snapshot(
            9,
            vec![child_record(
                "parent-1",
                "child-1",
                4,
                "request-1",
                6,
                ChildApprovalState::Pending,
            )],
        )),
    })
    .await
    .unwrap();

    let question = app.pending_question.as_ref().unwrap();
    assert_eq!(question.ui_id, ui_id);
    assert!(!question.identity_syncing);
    assert!(matches!(
        &question.kind,
        ActiveQuestionKind::ChildApproval(child)
            if child.child_attempt == 4 && child.version == 6
    ));
}

#[tokio::test]
async fn first_child_attempt_with_durable_version_is_actionable_and_terminally_removed() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-1".to_string());
    let changed = |status: &str, version: u64| AgentEvent::ChildApprovalChanged {
        parent_session_id: "parent-1".to_string(),
        child_session_id: "child-1".to_string(),
        child_attempt: 0,
        request_id: "request-1".to_string(),
        version,
        status: status.to_string(),
        reason: None,
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: "/workspace/child-1.txt".to_string(),
        created_at: "2026-08-14T00:00:00Z".to_string(),
        resolved_at: (status != "pending").then(|| "2026-08-14T00:00:01Z".to_string()),
    };

    app.handle_sse_event(changed("pending", 3)).unwrap();
    let question = app.pending_question.as_ref().unwrap();
    assert!(!question.identity_syncing);
    assert!(matches!(
        &question.kind,
        ActiveQuestionKind::ChildApproval(child)
            if child.child_attempt == 0 && child.version == 3
    ));
    assert!(app.pending_child_approvals.front().unwrap().authoritative);

    app.handle_sse_event(changed("approved", 4)).unwrap();
    assert!(app.pending_question.is_none());
    assert!(app.pending_child_approvals.is_empty());
}

#[tokio::test]
async fn older_child_snapshot_revision_cannot_erase_newer_pending_state() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-1".to_string());
    app.child_approval_snapshot_epoch = 4;
    app.handle_event(AppEvent::ChildApprovalSnapshotLoaded {
        epoch: 4,
        session_id: "parent-1".to_string(),
        result: Ok(child_snapshot(
            10,
            vec![child_record(
                "parent-1",
                "child-1",
                2,
                "request-1",
                7,
                ChildApprovalState::Pending,
            )],
        )),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_some());

    app.child_approval_snapshot_epoch = 5;
    app.handle_event(AppEvent::ChildApprovalSnapshotLoaded {
        epoch: 5,
        session_id: "parent-1".to_string(),
        result: Ok(child_snapshot(9, Vec::new())),
    })
    .await
    .unwrap();
    assert_eq!(app.child_approval_revision, 10);
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::ChildApproval(child)
            if child.child_attempt == 2 && child.version == 7
    ));
}

#[tokio::test]
async fn concurrent_child_approvals_queue_and_stale_attempts_cannot_clear_newer_work() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-1".to_string());
    let changed = |child: &str, attempt: u32, request: &str, version: u64, status: &str| {
        AgentEvent::ChildApprovalChanged {
            parent_session_id: "parent-1".to_string(),
            child_session_id: child.to_string(),
            child_attempt: attempt,
            request_id: request.to_string(),
            version,
            status: status.to_string(),
            reason: None,
            tool_name: "Write".to_string(),
            permission: "write_file".to_string(),
            resource: format!("/workspace/{child}.txt"),
            created_at: "2026-08-14T00:00:00Z".to_string(),
            resolved_at: (status != "pending").then(|| "2026-08-14T00:00:01Z".to_string()),
        }
    };

    app.handle_sse_event(changed("child-a", 1, "shared", 1, "pending"))
        .unwrap();
    app.handle_sse_event(changed("child-b", 1, "request-b", 1, "pending"))
        .unwrap();
    assert_eq!(app.pending_child_approvals.len(), 2);
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::ChildApproval(child) if child.child_session_id == "child-a"
    ));

    app.handle_sse_event(changed("child-a", 0, "shared", 99, "expired"))
        .unwrap();
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::ChildApproval(child) if child.child_attempt == 1
    ));

    app.handle_sse_event(changed("child-a", 1, "shared", 2, "approved"))
        .unwrap();
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::ChildApproval(child) if child.child_session_id == "child-b"
    ));

    app.handle_sse_event(changed("child-a", 2, "shared", 1, "pending"))
        .unwrap();
    app.handle_sse_event(changed("child-a", 1, "shared", 100, "expired"))
        .unwrap();
    assert!(app.pending_child_approvals.iter().any(|queued| {
        queued.record.child_session_id == "child-a"
            && queued.record.child_attempt == 2
            && queued.record.request_id == "shared"
    }));

    app.handle_sse_event(changed("child-b", 1, "request-b", 2, "denied"))
        .unwrap();
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::ChildApproval(child)
            if child.child_session_id == "child-a" && child.child_attempt == 2
    ));
}

#[tokio::test]
async fn parent_question_keeps_child_queued_until_parent_answer_completes() {
    let mut app = app_with_question(vec!["Continue"]);
    app.handle_sse_event(AgentEvent::ChildApprovalChanged {
        parent_session_id: "sess-1".to_string(),
        child_session_id: "child-1".to_string(),
        child_attempt: 2,
        request_id: "child-request".to_string(),
        version: 4,
        status: "pending".to_string(),
        reason: None,
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: "/workspace/child-1.txt".to_string(),
        created_at: "2026-08-14T00:00:00Z".to_string(),
        resolved_at: None,
    })
    .unwrap();
    assert!(matches!(
        app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::Clarification
    ));
    assert_eq!(app.pending_child_approvals.len(), 1);

    let identity = question_identity(&app);
    let epoch = app.answer_epoch;
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch,
        identity,
        answer: "Continue".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "completed".to_string(),
        }),
    })
    .await
    .unwrap();
    assert!(matches!(
        &app.pending_question.as_ref().unwrap().kind,
        ActiveQuestionKind::ChildApproval(child) if child.child_session_id == "child-1"
    ));
}

#[tokio::test]
async fn child_404_reconciles_snapshot_instead_of_retrying_a_stale_modal() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-1".to_string());
    app.handle_sse_event(AgentEvent::ChildApprovalChanged {
        parent_session_id: "parent-1".to_string(),
        child_session_id: "child-1".to_string(),
        child_attempt: 2,
        request_id: "request-1".to_string(),
        version: 4,
        status: "pending".to_string(),
        reason: None,
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: "/workspace/child-1.txt".to_string(),
        created_at: "2026-08-14T00:00:00Z".to_string(),
        resolved_at: None,
    })
    .unwrap();
    app.pending_question.as_mut().unwrap().submitting = true;
    let identity = question_identity(&app);
    let epoch = app.answer_epoch;
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch,
        identity,
        answer: "Approve child action".to_string(),
        result: Err(RespondFailure::rejected(
            reqwest::StatusCode::NOT_FOUND,
            r#"{"delivered":false}"#.to_string(),
        )),
    })
    .await
    .unwrap();
    let question = app.pending_question.as_ref().unwrap();
    assert!(!question.submitting);
    assert!(question.error.as_deref().unwrap().contains("refreshing"));

    let snapshot_epoch = app.child_approval_snapshot_epoch;
    app.handle_event(AppEvent::ChildApprovalSnapshotLoaded {
        epoch: snapshot_epoch,
        session_id: "parent-1".to_string(),
        result: Ok(child_snapshot(9, Vec::new())),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_none());
    assert!(app.pending_child_approvals.is_empty());
}

#[tokio::test]
async fn reconnect_reconciles_a_generic_event_into_the_exact_typed_request() {
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    let ui_id = app.pending_question.as_ref().unwrap().ui_id.clone();
    app.pending_question.as_mut().unwrap().identity_syncing = true;
    app.pending_reconcile_epoch = 7;
    let epoch = app.answer_epoch;

    app.handle_event(AppEvent::PendingQuestionReconciled {
        session_id: "sess-1".to_string(),
        epoch,
        reconcile_epoch: 7,
        result: Ok(PendingQuestion {
            has_pending_question: true,
            question: "Run this command?".to_string(),
            options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
            allow_custom: true,
            tool_call_id: Some("tool-1".to_string()),
            tool_name: Some("Bash".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Permission),
            permission_request: Some(sample_permission_request(
                "sess-1",
                "tool-1",
                vec![
                    PermissionDecisionKind::AllowOnce,
                    PermissionDecisionKind::DenyOnce,
                ],
            )),
            tool_arguments: Some(serde_json::json!({"command": "cargo test"})),
            proposed_file_change: None,
            tool_arguments_truncated: false,
        }),
    })
    .await
    .unwrap();

    let question = app.pending_question.as_ref().unwrap();
    assert_eq!(
        question.ui_id, ui_id,
        "reconnect must preserve UI focus identity"
    );
    assert!(!question.identity_syncing);
    assert!(!question.allow_custom);
    assert!(question.options.is_empty());
    assert!(matches!(
        &question.kind,
        ActiveQuestionKind::Permission(PermissionQuestion { request, .. })
            if request.request_id == "tool-1" && request.policy_revision == 41
    ));
}

#[tokio::test]
async fn child_approval_from_an_old_parent_cannot_cross_a_session_switch() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent-old".to_string());
    app.handle_sse_event(AgentEvent::ChildApprovalRequested {
        child_session_id: "child-old".to_string(),
        request_id: "request-old".to_string(),
        tool_name: "Write".to_string(),
        permission: "write_file".to_string(),
        resource: "/workspace/old".to_string(),
    })
    .unwrap();
    let old_identity = question_identity(&app);
    let old_epoch = app.answer_epoch;

    app.opening_session_id = Some("parent-new".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "parent-new".to_string(),
        epoch: 0,
        result: Ok(opened(Vec::new())),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("parent-new"));
    assert!(app.pending_question.is_none());

    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: old_epoch,
        identity: old_identity,
        answer: "Approve child action".to_string(),
        result: Ok(AnswerSubmissionOutcome::ChildApproval),
    })
    .await
    .unwrap();
    app.handle_sse_event(AgentEvent::ChildApprovalChanged {
        parent_session_id: "parent-old".to_string(),
        child_session_id: "child-old".to_string(),
        child_attempt: 1,
        request_id: "request-old".to_string(),
        version: 2,
        status: "pending".to_string(),
        reason: None,
        tool_name: "Write".to_string(),
        resource: "/workspace/old".to_string(),
        permission: "write_file".to_string(),
        created_at: String::new(),
        resolved_at: None,
    })
    .unwrap();
    assert!(app.pending_question.is_none());
    assert_eq!(app.chat.session_id.as_deref(), Some("parent-new"));
}

#[tokio::test]
async fn global_allow_create_and_edit_require_independent_exact_confirmation() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let (tx, _rx) = mpsc::unbounded_channel();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.event_tx = Some(tx);
    app.config.permissions.snapshot = Some(permission_policy(4, Vec::new()));
    let mut created = permission_rule(
        "global-create",
        PermissionRuleEffect::Allow,
        PermissionRuleScope::Global,
        &format!("{} MATCHER-TAIL-642", "/global/segment/".repeat(120)),
    );
    created.matcher.kind = PermissionMatcherKind::PathSubtree;
    app.open_permission_editor(
        PermissionEditorMode::Create,
        serde_json::to_string_pretty(&created).unwrap(),
    );
    app.handle_permission_editor_key(key(KeyCode::F(2)))
        .unwrap();
    assert!(app.permission_rule_confirm.is_some());
    assert!(!app.permission_editor.as_ref().unwrap().submitting);
    let confirm = app.permission_rule_confirm.as_ref().unwrap();
    assert!(confirm.exact_text().contains("MATCHER-TAIL-642"));

    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    assert!(
        app.permission_rule_confirm
            .as_ref()
            .unwrap()
            .max_scroll
            .get()
            > 0
    );
    app.handle_permission_rule_confirm_key(key(KeyCode::End));
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(
        text.contains("MATCHER-TAIL-642"),
        "full matcher was not reachable: {text}"
    );

    app.handle_permission_rule_confirm_key(key(KeyCode::Enter));
    assert!(app.permission_rule_confirm.as_ref().unwrap().submitting);
    assert!(app.permission_editor.as_ref().unwrap().submitting);

    let original = permission_rule(
        "global-edit",
        PermissionRuleEffect::Deny,
        PermissionRuleScope::Global,
        "/old",
    );
    let mut edited = original.clone();
    edited.effect = PermissionRuleEffect::Allow;
    edited.matcher.value = "/expanded".to_string();
    let mut edit_app = App::new(BambooClient::new("http://127.0.0.1:0"));
    edit_app.config.permissions.snapshot = Some(permission_policy(8, vec![original]));
    edit_app.open_permission_editor(
        PermissionEditorMode::Edit {
            rule_id: edited.id.clone(),
        },
        serde_json::to_string_pretty(&edited).unwrap(),
    );
    edit_app
        .handle_permission_editor_key(key(KeyCode::F(2)))
        .unwrap();
    assert!(edit_app.permission_rule_confirm.is_some());
    assert!(!edit_app.permission_editor.as_ref().unwrap().submitting);
}

#[tokio::test]
async fn permission_policy_409_preserves_draft_and_session_412_requires_reconfirmation() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let draft = r#"{"id":"keep-this-draft"}"#;
    app.permission_editor = Some(PermissionEditor {
        epoch: 12,
        mode: PermissionEditorMode::Create,
        expected_revision: 4,
        textarea: TextArea::new(vec![draft.to_string()]),
        error: None,
        submitting: true,
        refresh_revision_on_load: false,
    });
    app.permission_rule_confirm = Some(PermissionRuleConfirm {
        epoch: 12,
        mode: PermissionEditorMode::Create,
        expected_revision: 4,
        rule: permission_rule(
            "global-create",
            PermissionRuleEffect::Allow,
            PermissionRuleScope::Global,
            "/global",
        ),
        scroll: 0,
        max_scroll: Cell::new(0),
        error: None,
        submitting: true,
    });
    app.handle_event(AppEvent::PermissionRuleSaved {
        epoch: 12,
        result: Err(crate::api::PermissionMutationFailure::test_conflict()),
    })
    .await
    .unwrap();
    let editor = app.permission_editor.as_ref().expect("draft remains open");
    assert_eq!(editor.textarea.lines().join("\n"), draft);
    assert!(!editor.submitting);
    assert!(editor.error.as_deref().unwrap().contains("draft preserved"));
    assert!(
        app.permission_rule_confirm.is_none(),
        "a CAS conflict must invalidate the reviewed global rule"
    );

    app.chat.session_id = Some("permission-session".to_string());
    app.permission_mode_epoch = 21;
    app.permission_mode_confirm = Some(PermissionModeConfirm {
        epoch: 21,
        session_id: "permission-session".to_string(),
        from: SessionPermissionMode::Default,
        to: SessionPermissionMode::Bypass,
        metadata_version: 7,
        error: None,
        submitting: true,
    });
    app.handle_event(AppEvent::PermissionModePatched {
        epoch: 21,
        session_id: "permission-session".to_string(),
        result: Err(crate::api::SessionMutationFailure::test_conflict(8)),
    })
    .await
    .unwrap();
    let confirm = app
        .permission_mode_confirm
        .as_ref()
        .expect("412 keeps a confirmation boundary");
    assert!(!confirm.submitting);
    assert!(confirm.error.as_deref().unwrap().contains("confirm again"));
    assert_eq!(app.chat.permission_mode, SessionPermissionMode::Default);

    app.handle_permission_mode_confirm_key(key(KeyCode::Char('b')));
    assert!(app.permission_mode_confirm.is_some());
    assert_eq!(app.chat.permission_mode, SessionPermissionMode::Default);
    app.handle_permission_mode_confirm_key(key(KeyCode::Esc));
    assert!(app.permission_mode_confirm.is_none());
}

#[tokio::test]
async fn permission_policy_loads_are_epoch_guarded_and_revision_monotonic() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.permission_policy_epoch = 5;
    app.config.permissions.snapshot = Some(permission_policy(
        10,
        vec![permission_rule(
            "current",
            PermissionRuleEffect::Allow,
            PermissionRuleScope::Global,
            "/current",
        )],
    ));

    app.handle_event(AppEvent::PermissionPolicyLoaded {
        epoch: 4,
        result: Ok(permission_policy(
            99,
            vec![permission_rule(
                "stale-epoch",
                PermissionRuleEffect::Deny,
                PermissionRuleScope::Global,
                "/stale",
            )],
        )),
    })
    .await
    .unwrap();
    assert_eq!(
        app.config.permissions.selected_rule().unwrap().id,
        "current"
    );

    app.handle_event(AppEvent::PermissionPolicyLoaded {
        epoch: 5,
        result: Ok(permission_policy(
            9,
            vec![permission_rule(
                "stale-revision",
                PermissionRuleEffect::Deny,
                PermissionRuleScope::Global,
                "/stale",
            )],
        )),
    })
    .await
    .unwrap();
    assert_eq!(
        app.config.permissions.snapshot.as_ref().unwrap().revision,
        10
    );

    app.handle_event(AppEvent::PermissionPolicyLoaded {
        epoch: 5,
        result: Ok(permission_policy(
            11,
            vec![permission_rule(
                "newest",
                PermissionRuleEffect::AlwaysAsk,
                PermissionRuleScope::Workspace,
                "/workspace/new",
            )],
        )),
    })
    .await
    .unwrap();
    assert_eq!(
        app.config.permissions.snapshot.as_ref().unwrap().revision,
        11
    );
    assert_eq!(app.config.permissions.selected_rule().unwrap().id, "newest");
}

#[tokio::test]
async fn delete_conflict_closes_confirmation_and_reopen_uses_full_current_rule() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let stale = permission_rule(
        "rule-1",
        PermissionRuleEffect::Allow,
        PermissionRuleScope::Global,
        "/old",
    );
    app.config.permissions.snapshot = Some(permission_policy(3, vec![stale.clone()]));
    app.permission_delete = Some(PermissionDeleteConfirm {
        rule_id: stale.id.clone(),
        rule: stale,
        expected_revision: 3,
        error: None,
        submitting: true,
    });
    app.handle_event(AppEvent::PermissionRuleDeleted {
        rule_id: "rule-1".to_string(),
        result: Err(crate::api::PermissionMutationFailure::test_conflict()),
    })
    .await
    .unwrap();
    assert!(app.permission_delete.is_none());

    let current = permission_rule(
        "rule-1",
        PermissionRuleEffect::Deny,
        PermissionRuleScope::Workspace,
        "/workspace/current",
    );
    app.config.permissions.snapshot = Some(permission_policy(4, vec![current]));
    app.handle_permissions_key(key(KeyCode::Char('d')));
    let confirm = app
        .permission_delete
        .as_ref()
        .expect("destructive retry requires a fresh confirmation");
    assert_eq!(confirm.expected_revision, 4);
    assert_eq!(confirm.rule.effect, PermissionRuleEffect::Deny);
    assert_eq!(confirm.rule.scope, PermissionRuleScope::Workspace);
    assert_eq!(confirm.rule.matcher.value, "/workspace/current");

    let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    for expected in ["Deny", "Workspace", "/workspace/current", "revision 4"] {
        assert!(text.contains(expected), "missing {expected:?}: {text}");
    }
}

#[tokio::test]
async fn permission_mode_confirmation_is_invalidated_on_session_switch_and_new_session() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("old-session".to_string());
    app.permission_mode_epoch = 12;
    app.permission_mode_confirm = Some(PermissionModeConfirm {
        epoch: 12,
        session_id: "old-session".to_string(),
        from: SessionPermissionMode::Default,
        to: SessionPermissionMode::Bypass,
        metadata_version: 7,
        error: None,
        submitting: false,
    });
    app.opening_session_id = Some("new-session".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "new-session".to_string(),
        epoch: 0,
        result: Ok(opened(Vec::new())),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("new-session"));
    assert!(app.permission_mode_confirm.is_none());
    assert_ne!(app.permission_mode_epoch, 12);
    app.handle_permission_mode_confirm_key(key(KeyCode::Char('b')));
    assert_eq!(app.chat.permission_mode, SessionPermissionMode::Default);

    let epoch = app.permission_mode_epoch;
    app.permission_mode_confirm = Some(PermissionModeConfirm {
        epoch,
        session_id: "new-session".to_string(),
        from: SessionPermissionMode::Default,
        to: SessionPermissionMode::Bypass,
        metadata_version: 8,
        error: None,
        submitting: false,
    });
    app.new_session();
    assert!(app.permission_mode_confirm.is_none());
    assert!(app.chat.session_id.is_none());
    assert_eq!(app.chat.permission_mode, SessionPermissionMode::Default);
}

#[tokio::test]
async fn option_navigation_and_custom_toggle() {
    let mut app = app_with_question(vec!["Approve", "Deny"]);

    // Down moves the selection, clamped; Up moves back, clamped at 0.
    app.handle_question_key(key(KeyCode::Down)).await.unwrap();
    assert_eq!(app.pending_question.as_ref().unwrap().selected, 1);
    app.handle_question_key(key(KeyCode::Down)).await.unwrap();
    assert_eq!(app.pending_question.as_ref().unwrap().selected, 1); // clamped
    app.handle_question_key(key(KeyCode::Up)).await.unwrap();
    assert_eq!(app.pending_question.as_ref().unwrap().selected, 0);

    // `c` switches to free-text; typing fills the buffer; Esc returns to options.
    app.handle_question_key(key(KeyCode::Char('c')))
        .await
        .unwrap();
    assert!(app.pending_question.as_ref().unwrap().custom.is_some());
    app.handle_question_key(key(KeyCode::Char('h')))
        .await
        .unwrap();
    app.handle_question_key(key(KeyCode::Char('i')))
        .await
        .unwrap();
    assert_eq!(
        app.pending_question.as_ref().unwrap().custom.as_deref(),
        Some("hi")
    );
    app.handle_question_key(key(KeyCode::Backspace))
        .await
        .unwrap();
    assert_eq!(
        app.pending_question.as_ref().unwrap().custom.as_deref(),
        Some("h")
    );
    app.handle_question_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.pending_question.as_ref().unwrap().custom.is_none());
}

#[tokio::test]
async fn submitting_without_matching_session_keeps_the_question() {
    // The modal is bound to sess-1. If the active chat no longer matches,
    // keep the draft/question and refuse to send it anywhere.
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    app.chat.session_id = None;
    assert!(app.chat.session_id.is_none());
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.pending_question.is_some());
    assert!(!app.pending_question.as_ref().unwrap().submitting);
    assert!(app
        .notifications
        .last()
        .is_some_and(|notice| notice.text.contains("different session")));
}

#[tokio::test]
async fn closed_questions_never_expose_custom_input() {
    let mut app = app_with_question(vec!["One"]);
    app.pending_question.as_mut().unwrap().allow_custom = false;

    app.handle_question_key(key(KeyCode::Char('c')))
        .await
        .unwrap();

    assert!(app.pending_question.as_ref().unwrap().custom.is_none());

    let closed_empty = active_question(
        "sess-1",
        "No choices".to_string(),
        None,
        "tool-closed",
        false,
        "must not open",
    );
    assert!(closed_empty.custom.is_none());
}

#[test]
fn modal_hints_follow_allow_custom_at_narrow_width() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut closed = app_with_question(vec!["One", "Two"]);
    closed.pending_question.as_mut().unwrap().allow_custom = false;
    let backend = TestBackend::new(60, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &closed))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(!text.contains("custom"));
    assert!(text.contains("v inspect"));

    let open = app_with_question(vec!["One", "Two"]);
    terminal
        .draw(|frame| crate::ui::render(frame, &open))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(text.contains("c custom answer"));
}

#[test]
fn http_and_sse_build_equivalent_typed_question_state() {
    let pending = PendingQuestion {
        has_pending_question: true,
        question: "Choose carefully".to_string(),
        options: Some(vec!["A".to_string(), "B".to_string()]),
        allow_custom: false,
        tool_call_id: Some("call-7".to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        source: Some("pause_tool".to_string()),
        interaction_kind: Some(PendingInteractionKind::Clarification),
        ..PendingQuestion::default()
    };
    let http = ActiveQuestion::from_pending(
        "test:question:http".to_string(),
        "sess-7".to_string(),
        &pending,
        String::new(),
    );
    let sse = active_question(
        "sess-7",
        pending.question.clone(),
        pending.options.clone(),
        "call-7",
        pending.allow_custom,
        "",
    );

    assert_eq!(http.identity(), sse.identity());
    assert_eq!(http.tool_name, sse.tool_name);
    assert_eq!(http.source, sse.source);
    assert_eq!(http.options, sse.options);
    assert_eq!(http.allow_custom, sse.allow_custom);
    assert_eq!(http.custom, sse.custom);
}

#[tokio::test]
async fn numeric_jump_reaches_and_submits_option_beyond_nine() {
    let options = (1..=12)
        .map(|number| format!("exact option {number}"))
        .collect::<Vec<_>>();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let (client, server) = spawn_answer_test_server("sess-1").await;
    app.client = client;
    app.chat.session_id = Some("sess-1".to_string());
    app.pending_question = Some(active_question(
        "sess-1",
        "Pick".to_string(),
        Some(options),
        "tool-12",
        false,
        "",
    ));

    app.handle_question_key(key(KeyCode::Char('g')))
        .await
        .unwrap();
    app.handle_question_key(key(KeyCode::Char('1')))
        .await
        .unwrap();
    app.handle_question_key(key(KeyCode::Char('2')))
        .await
        .unwrap();
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    assert_eq!(app.pending_question.as_ref().unwrap().selected, 11);

    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    let event = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event,
        AppEvent::AnswerSubmitted {
            answer,
            identity: QuestionIdentity {
                tool_call_id: Some(tool_call_id),
                ..
            },
            ..
        } if answer == "exact option 12" && tool_call_id == "tool-12"
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn duplicate_labels_remain_distinct_ordered_choices() {
    let mut app = app_with_question(vec!["Same", "Same", "Other"]);
    app.handle_question_key(key(KeyCode::Char('g')))
        .await
        .unwrap();
    app.handle_question_key(key(KeyCode::Char('2')))
        .await
        .unwrap();
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();

    let question = app.pending_question.as_ref().unwrap();
    assert_eq!(question.options.len(), 3);
    assert_eq!(question.selected, 1);
    assert_eq!(question.options[0], question.options[1]);
}

#[test]
fn long_unicode_question_and_option_are_inspectable_at_common_widths() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    for width in [60, 80, 120] {
        let question = format!(
            "START-问题🎋\n{}\nQUESTION_END",
            "长文本 🚀 wrapped words ".repeat(80)
        );
        let option = format!(
            "OPTION_START\n{}\nOPTION_END",
            "选项 🌟 wrapped words ".repeat(80)
        );
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.pending_question = Some(active_question(
            "sess-1",
            question,
            Some(vec![option]),
            "tool-1",
            false,
            "",
        ));
        let backend = TestBackend::new(width, 24);
        let mut terminal = Terminal::new(backend).unwrap();

        app.pending_question.as_mut().unwrap().inspecting = true;
        app.pending_question.as_mut().unwrap().inspect_scroll = u16::MAX;
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("QUESTION_END"), "width {width}");

        let question_state = app.pending_question.as_mut().unwrap();
        question_state.inspect_option = true;
        question_state.inspect_scroll = u16::MAX;
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("OPTION_END"), "width {width}");
    }
}

#[tokio::test]
async fn inspector_scroll_normalizes_after_terminal_width_increases() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.pending_question = Some(active_question(
        "sess-1",
        "wrapped question words ".repeat(160),
        Some(vec!["A".to_string()]),
        "tool-1",
        false,
        "",
    ));
    let question = app.pending_question.as_mut().unwrap();
    question.inspecting = true;
    question.inspect_scroll = u16::MAX;

    let mut narrow = Terminal::new(TestBackend::new(60, 24)).unwrap();
    narrow.draw(|frame| crate::ui::render(frame, &app)).unwrap();
    let narrow_max = app
        .pending_question
        .as_ref()
        .unwrap()
        .inspect_max_scroll
        .get();

    let mut wide = Terminal::new(TestBackend::new(120, 24)).unwrap();
    wide.draw(|frame| crate::ui::render(frame, &app)).unwrap();
    let wide_max = app
        .pending_question
        .as_ref()
        .unwrap()
        .inspect_max_scroll
        .get();
    assert!(wide_max < narrow_max);

    app.handle_question_key(key(KeyCode::Up)).await.unwrap();
    assert_eq!(
        app.pending_question.as_ref().unwrap().inspect_scroll,
        wide_max.saturating_sub(1)
    );
}

#[tokio::test]
async fn replay_preserves_draft_selection_and_submission_state() {
    let mut app = app_with_question(vec!["A", "B"]);
    app.handle_question_key(key(KeyCode::Char('c')))
        .await
        .unwrap();
    for ch in "draft".chars() {
        app.handle_question_key(key(KeyCode::Char(ch)))
            .await
            .unwrap();
    }
    app.handle_question_key(key(KeyCode::Esc)).await.unwrap();
    app.handle_question_key(key(KeyCode::Down)).await.unwrap();
    app.pending_question.as_mut().unwrap().submitting = true;
    let epoch = app.answer_epoch;

    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "Run this command?".to_string(),
        options: Some(vec!["A".to_string(), "B".to_string()]),
        tool_call_id: Some("tool-1".to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        allow_custom: true,
        source: Some("pause_tool".to_string()),
    })
    .unwrap();

    let replayed = app.pending_question.as_ref().unwrap();
    assert_eq!(app.answer_epoch, epoch);
    assert_eq!(replayed.selected, 1);
    assert_eq!(replayed.custom_draft, "draft");
    assert!(replayed.submitting);
}

#[test]
fn question_ui_identity_survives_protocol_identity_hydration() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-legacy".to_string());
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "Legacy question".to_string(),
        options: Some(vec!["A".to_string()]),
        tool_call_id: None,
        tool_name: Some("ConclusionWithOptions".to_string()),
        allow_custom: false,
        source: Some("pause_tool".to_string()),
    })
    .unwrap();

    let ui_id = app.pending_question.as_ref().unwrap().ui_id.clone();
    app.chat.focused_block = Some(ui_id.clone());
    let incoming = app.question_from_pending(
        "sess-legacy".to_string(),
        &PendingQuestion {
            has_pending_question: true,
            question: "Legacy question".to_string(),
            options: Some(vec!["A".to_string()]),
            allow_custom: false,
            tool_call_id: Some("durable-tool-id".to_string()),
            tool_name: Some("ConclusionWithOptions".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Clarification),
            ..PendingQuestion::default()
        },
    );
    assert!(app
        .pending_question
        .as_ref()
        .unwrap()
        .can_hydrate_identity_from(&incoming));
    app.pending_question
        .as_mut()
        .unwrap()
        .refresh_contract(incoming);

    let hydrated = app.pending_question.as_ref().unwrap();
    assert_eq!(hydrated.tool_call_id.as_deref(), Some("durable-tool-id"));
    assert_eq!(hydrated.ui_id, ui_id);
    assert_eq!(app.chat.focused_block.as_deref(), Some(ui_id.as_str()));
    assert_eq!(app.conversation_blocks().last().unwrap().id, ui_id);
}

#[tokio::test]
async fn replay_of_a_dismissed_question_keeps_it_dismissed() {
    let mut app = app_with_question(vec!["A", "B"]);
    app.handle_question_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.pending_question.is_none());

    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "Run this command?".to_string(),
        options: Some(vec!["Updated A".to_string(), "Updated B".to_string()]),
        tool_call_id: Some("tool-1".to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        allow_custom: false,
        source: Some("pause_tool".to_string()),
    })
    .unwrap();

    assert!(app.pending_question.is_none());
    let dismissed = app.dismissed_question.as_ref().unwrap();
    assert_eq!(dismissed.options, ["Updated A", "Updated B"]);
    assert!(app.status_message.contains("remains dismissed"));
}

#[tokio::test]
async fn a_new_question_discards_the_old_dismissed_cache() {
    let mut app = app_with_question(vec!["Old"]);
    app.handle_question_key(key(KeyCode::Esc)).await.unwrap();

    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "New question".to_string(),
        options: Some(vec!["New answer".to_string()]),
        tool_call_id: Some("tool-2".to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        allow_custom: false,
        source: Some("pause_tool".to_string()),
    })
    .unwrap();
    assert!(app.dismissed_question.is_none());

    let identity = question_identity(&app);
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: app.answer_epoch,
        identity,
        answer: "New answer".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "started".to_string(),
        }),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_none());
    assert!(app.dismissed_question.is_none());

    app.reopen_pending_question();
    assert!(
        app.pending_question.is_none(),
        "Ctrl+Q must not resurrect the old consumed question"
    );
}

async fn reopen_question(app: &mut App, second_option: &str, tool_call_id: &str) {
    app.opening_session_id = Some("sess-2".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "sess-2".to_string(),
        epoch: 0,
        result: Ok(OpenedSession {
            parent_session_id: None,
            messages: Vec::new(),
            model: "model".to_string(),
            provider: None,
            reasoning_effort: None,
            project_id: None,
            permission_mode: SessionPermissionMode::Default,
            bypass_permissions: false,
            is_running: false,
            running_child_count: 0,
            last_run_status: None,
            pending: None,
            truncated: false,
            total_message_count: 0,
        }),
    })
    .await
    .unwrap();
    app.opening_session_id = Some("sess-1".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "sess-1".to_string(),
        epoch: 0,
        result: Ok(OpenedSession {
            parent_session_id: None,
            messages: Vec::new(),
            model: "model".to_string(),
            provider: None,
            reasoning_effort: None,
            project_id: None,
            permission_mode: SessionPermissionMode::Default,
            bypass_permissions: false,
            is_running: false,
            running_child_count: 0,
            last_run_status: None,
            pending: Some(PendingQuestion {
                has_pending_question: true,
                question: "Run this command?".to_string(),
                options: Some(vec!["A".to_string(), second_option.to_string()]),
                allow_custom: true,
                tool_call_id: Some(tool_call_id.to_string()),
                tool_name: Some("ConclusionWithOptions".to_string()),
                source: Some("pause_tool".to_string()),
                interaction_kind: Some(PendingInteractionKind::Clarification),
                ..PendingQuestion::default()
            }),
            truncated: false,
            total_message_count: 0,
        }),
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn custom_draft_survives_session_switch_and_reconnect() {
    let mut app = app_with_question(vec!["A", "B"]);
    app.handle_question_key(key(KeyCode::Char('c')))
        .await
        .unwrap();
    for ch in "keep me".chars() {
        app.handle_question_key(key(KeyCode::Char(ch)))
            .await
            .unwrap();
    }

    reopen_question(&mut app, "B", "tool-1").await;

    assert_eq!(
        app.pending_question.as_ref().unwrap().custom_draft,
        "keep me"
    );
    app.handle_question_key(key(KeyCode::Char('c')))
        .await
        .unwrap();
    assert_eq!(
        app.pending_question.as_ref().unwrap().custom.as_deref(),
        Some("keep me")
    );
}

#[tokio::test]
async fn legacy_custom_draft_migrates_after_exact_pending_identity_arrives() {
    let mut app = app_with_question(vec!["A", "B"]);
    let legacy = app.pending_question.as_mut().unwrap();
    legacy.tool_call_id = None;
    legacy.identity_syncing = true;
    app.handle_question_key(key(KeyCode::Char('c')))
        .await
        .unwrap();
    for ch in "保留这个答案".chars() {
        app.handle_question_key(key(KeyCode::Char(ch)))
            .await
            .unwrap();
    }

    reopen_question(&mut app, "B", "tool-1").await;

    let restored = app.pending_question.as_ref().unwrap();
    assert_eq!(restored.tool_call_id.as_deref(), Some("tool-1"));
    assert_eq!(restored.custom_draft, "保留这个答案");
}

#[tokio::test]
async fn legacy_custom_draft_does_not_cross_a_changed_question_contract() {
    let mut app = app_with_question(vec!["A", "B"]);
    let legacy = app.pending_question.as_mut().unwrap();
    legacy.tool_call_id = None;
    legacy.identity_syncing = true;
    legacy.custom_draft = "must stay with the old choices".to_string();

    reopen_question(&mut app, "different", "tool-new").await;

    assert!(app
        .pending_question
        .as_ref()
        .unwrap()
        .custom_draft
        .is_empty());
}

#[test]
fn question_draft_cache_is_bounded() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let oldest = QuestionDraftKey::new(
        "session-0".to_string(),
        Some("tool-0".to_string()),
        "question".to_string(),
        vec!["A".to_string()],
        true,
    );
    for index in 0..=MAX_QUESTION_DRAFTS {
        app.store_question_draft(
            QuestionDraftKey::new(
                format!("session-{index}"),
                Some(format!("tool-{index}")),
                "question".to_string(),
                vec!["A".to_string()],
                true,
            ),
            format!("draft-{index}"),
        );
    }

    assert_eq!(app.question_drafts.len(), MAX_QUESTION_DRAFTS);
    assert_eq!(app.question_draft_order.len(), MAX_QUESTION_DRAFTS);
    assert!(!app.question_drafts.contains_key(&oldest));
}

#[tokio::test]
async fn stale_pending_fetch_cannot_replace_another_session_question() {
    let mut app = app_with_question(vec!["Current"]);
    let original = app.pending_question.as_ref().unwrap().identity();
    app.handle_event(AppEvent::PendingQuestionChecked {
        session_id: "sess-old".to_string(),
        epoch: app.answer_epoch,
        result: Ok(PendingQuestion {
            has_pending_question: true,
            question: "Stale".to_string(),
            options: Some(vec!["Wrong".to_string()]),
            allow_custom: false,
            tool_call_id: Some("stale-tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Clarification),
            ..Default::default()
        }),
    })
    .await
    .unwrap();

    assert_eq!(app.pending_question.as_ref().unwrap().identity(), original);
}

#[test]
fn question_modal_renders_without_panicking() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let app = app_with_question(vec!["Approve", "Deny"]);
    let backend = TestBackend::new(60, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| crate::ui::render(f, &app)).unwrap();

    // The rendered buffer should contain the question and an option label.
    let buf = terminal.backend().buffer().clone();
    let text: String = buf.content().iter().map(|c| c.symbol()).collect();
    assert!(text.contains("Run this command?"), "question text missing");
    assert!(text.contains("Approve"), "option label missing");
    assert!(text.contains("Enter answer"), "question action missing");
}

fn minimum_modal_fingerprint(app: &App) -> u64 {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, app))
        .unwrap();
    let buffer = terminal.backend().buffer();
    let mut hash = 0xcbf29ce484222325_u64;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
    };
    feed(&buffer.area.width.to_le_bytes());
    feed(&buffer.area.height.to_le_bytes());
    for cell in buffer.content() {
        feed(cell.symbol().as_bytes());
        feed(&[0]);
        feed(format!("{:?}|{:?}|{:?}", cell.fg, cell.bg, cell.modifier).as_bytes());
        feed(&[0xff]);
    }
    hash
}

#[test]
fn every_modal_has_a_fixed_full_buffer_golden_at_minimum_size() {
    let mut actual = Vec::new();

    let mut help = App::new(BambooClient::new("http://127.0.0.1:0"));
    help.help_visible = true;
    actual.push(minimum_modal_fingerprint(&help));

    let mut log = App::new(BambooClient::new("http://127.0.0.1:0"));
    log.notifications_visible = true;
    log.status_message = "状态🧭e\u{301}".to_string();
    actual.push(minimum_modal_fingerprint(&log));

    let mut delete = App::new(BambooClient::new("http://127.0.0.1:0"));
    delete.pending_delete = Some((
        "session-full-id".to_string(),
        "会话🧭e\u{301} long-unbroken-title".repeat(5),
    ));
    actual.push(minimum_modal_fingerprint(&delete));

    let mut schedule_delete = App::new(BambooClient::new("http://127.0.0.1:0"));
    schedule_delete.pending_schedule_delete = Some((
        "schedule-full-id".to_string(),
        "计划🧭e\u{301} long-unbroken-name".repeat(5),
    ));
    actual.push(minimum_modal_fingerprint(&schedule_delete));

    let mut schedule = App::new(BambooClient::new("http://127.0.0.1:0"));
    schedule.schedule_form = Some(ScheduleForm {
        name: "nightly-计划".to_string(),
        timing: "0 0 * * *".to_string(),
        prompt: format!("{}TAIL_🧭e\u{301}", "x".repeat(80)),
        field: 3,
        error: Some("Prompt cannot be empty".to_string()),
        ..Default::default()
    });
    actual.push(minimum_modal_fingerprint(&schedule));

    let mut config = App::new(BambooClient::new("http://127.0.0.1:0"));
    let mut textarea = TextArea::new(vec!["{ invalid JSON 配置🧭".to_string()]);
    apply_textarea_palette(&mut textarea, config.theme);
    config.config_editor = Some(ConfigEditor {
        textarea,
        error: Some("Invalid JSON at line 1".to_string()),
    });
    actual.push(minimum_modal_fingerprint(&config));

    let mut question = app_with_question(vec!["批准🧭", "Deny"]);
    question.pending_question.as_mut().unwrap().error = Some("Retry required".to_string());
    actual.push(minimum_modal_fingerprint(&question));

    let mut model = App::new(BambooClient::new("http://127.0.0.1:0"));
    model.model_picker = Some(model_picker(vec![catalog_model(
        "provider-a",
        "模型🧭e\u{301}",
        "Unicode model",
        "Provider A",
    )]));
    actual.push(minimum_modal_fingerprint(&model));

    let mut session = App::new(BambooClient::new("http://127.0.0.1:0"));
    let mut summary = bare_session("session-完整-id");
    summary.title = "会话🧭e\u{301}".to_string();
    summary.model = "provider/model".to_string();
    session.session_picker = Some(contextual_session_picker(vec![summary]));
    actual.push(minimum_modal_fingerprint(&session));

    let mut commands = App::new(BambooClient::new("http://127.0.0.1:0"));
    commands.open_command_palette(CommandPaletteTrigger::Global);
    actual.push(minimum_modal_fingerprint(&commands));

    let mut task_plan = App::new(BambooClient::new("http://127.0.0.1:0"));
    task_plan.chat.session_id = Some("root".to_string());
    task_plan.chat.task_progress.begin_refresh("root");
    task_plan.task_plan = Some(TaskPlanOverlayState::default());
    actual.push(minimum_modal_fingerprint(&task_plan));

    let mut subagents = App::new(BambooClient::new("http://127.0.0.1:0"));
    subagents.chat.session_id = Some("root".to_string());
    let mut root = SessionTreeSummary::placeholder("root");
    root.kind = SessionTreeKind::Root;
    root.title = "root agent".to_string();
    root.root_session_id = "root".to_string();
    let mut child = SessionTreeSummary::placeholder("child");
    child.kind = SessionTreeKind::Child;
    child.title = "child agent".to_string();
    child.parent_session_id = Some("root".to_string());
    child.root_session_id = "root".to_string();
    child.spawn_depth = 1;
    child.has_pending_question = true;
    let mut tree = SubagentTreeState::new(1, "root".to_string());
    tree.install_root(root.clone());
    tree.install_page(vec![root, child], 2, 100, 0, None);
    subagents.subagent_tree = Some(tree);
    actual.push(minimum_modal_fingerprint(&subagents));

    let mut serve = App::new(BambooClient::new("http://127.0.0.1:0"));
    serve.serve_offer = Some(ServeOffer {
        url: format!("http://127.0.0.1:9562/{}", "long-path-".repeat(12)),
    });
    actual.push(minimum_modal_fingerprint(&serve));

    assert_eq!(
        actual,
        vec![
            if cfg!(target_os = "macos") {
                14_204_012_440_519_388_443
            } else {
                1_476_286_688_018_062_438
            },
            17_834_027_550_822_363_739,
            17_756_585_848_801_451_862,
            9_768_235_100_311_109_645,
            15_361_603_810_980_377_359,
            14_839_815_545_818_862_244,
            14_001_204_281_749_812_417,
            3_082_197_214_727_898_618,
            14_040_885_768_871_576_942,
            1_872_964_058_003_881_112,
            10_297_461_319_307_885_699,
            11_688_443_165_488_407_791,
            7_080_015_168_463_480_579,
        ],
        "minimum-size modal golden changed"
    );
}

#[test]
fn long_custom_question_tail_and_actions_are_visible_at_minimum_size() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = app_with_question(vec![]);
    let question = app.pending_question.as_mut().unwrap();
    assert!(question.custom.is_some());
    question.custom = Some(format!(
        "{}CUSTOM_TAIL_终点🧭e\u{301}",
        "long-unbroken-".repeat(20)
    ));
    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(text.contains("CUSTOM_TAIL_"), "input tail missing:\n{text}");
    assert!(text.contains('终') && text.contains('点') && text.contains('🧭'));
    assert!(text.contains('▏'), "input cursor missing:\n{text}");
    assert!(
        text.contains("Enter answer"),
        "question action missing:\n{text}"
    );
}

#[tokio::test]
async fn sse_clarification_stays_visible_and_owns_input_over_config_editor() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-1".to_string());
    app.config_editor = Some(ConfigEditor {
        textarea: tui_textarea::TextArea::new(vec!["CONFIG_EDITOR_SENTINEL".to_string()]),
        error: None,
    });
    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "VISIBLE_SECURITY_DECISION".to_string(),
        options: Some(vec!["Approve exact capability".to_string()]),
        tool_call_id: Some("tool-security".to_string()),
        tool_name: Some("request_permissions".to_string()),
        allow_custom: false,
        source: Some("pause_tool".to_string()),
    })
    .unwrap();

    let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
    terminal.draw(|f| crate::ui::render(f, &app)).unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(text.contains("VISIBLE_SECURITY_DECISION"));
    assert!(text.contains("Clarification needed"));

    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(!app.pending_question.as_ref().unwrap().submitting);
    assert!(app.pending_question.as_ref().unwrap().identity_syncing);
    assert!(app.config_editor.is_some(), "editor draft stays suspended");
}

/// Enter dispatches the answer POST off the event loop: the modal stays
/// open in a submitting state with input disabled (no double-submit on
/// repeated Enter, no dismissal out from under the request), and the
/// spawned task posts exactly one `AnswerSubmitted` back through
/// `event_tx`.
#[tokio::test]
async fn submit_dispatches_async_and_sets_in_flight() {
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    let (client, server) = spawn_answer_test_server("sess-1").await;
    app.client = client;
    app.chat.session_id = Some("sess-1".to_string());
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();

    // The modal stays open, marked in flight — NOT cleared synchronously
    // (the old inline-await path cleared it only after the server reply).
    let q = app.pending_question.as_ref().expect("modal stays open");
    assert!(q.submitting, "submitting flag must be set");
    assert!(app.status_message.contains("Submitting"));

    // While in flight, every key is swallowed: navigation is frozen, a
    // repeated Enter is a no-op, and Esc cannot dismiss the modal.
    app.handle_question_key(key(KeyCode::Down)).await.unwrap();
    assert_eq!(app.pending_question.as_ref().unwrap().selected, 0);
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_question_key(key(KeyCode::Esc)).await.unwrap();
    assert!(
        app.pending_question.is_some(),
        "Esc is disabled while submitting"
    );

    // The spawned task posts its result back after the fresh SSE handshake;
    // the dispatch and its epoch/answer payload are what's under test.
    let event = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
        .await
        .expect("async result must be posted back")
        .expect("channel open");
    let AppEvent::AnswerSubmitted {
        epoch,
        answer,
        result,
        ..
    } = event
    else {
        panic!("expected AnswerSubmitted");
    };
    assert_eq!(answer, "Approve");
    assert_eq!(epoch, app.answer_epoch, "in-flight epoch is current");
    assert!(result.is_ok());
    // The swallowed repeat-Enter must not have dispatched a second POST.
    assert!(rx.try_recv().is_err(), "exactly one dispatch expected");
    server.await.unwrap();
}

/// A late `AnswerSubmitted` whose epoch no longer matches (the question
/// was superseded mid-flight by a new one arriving over SSE) is discarded
/// outright: it must neither clear the new modal nor flip streaming.
#[tokio::test]
async fn stale_epoch_answer_response_is_discarded() {
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    app.chat.session_id = Some("sess-1".to_string());
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    // Submit → the in-flight POST carries this epoch.
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    let stale_epoch = app.answer_epoch;
    let stale_identity = question_identity(&app);

    // A NEW question arrives before the response lands — supersedes it.
    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "Second question?".to_string(),
        options: Some(vec!["A".to_string(), "B".to_string()]),
        tool_call_id: Some("tool-2".to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        allow_custom: false,
        source: Some("pause_tool".to_string()),
    })
    .unwrap();
    assert_ne!(app.answer_epoch, stale_epoch, "supersede bumps the epoch");

    // The stale success response must be discarded, not applied.
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: stale_epoch,
        identity: stale_identity,
        answer: "Approve".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "started".to_string(),
        }),
    })
    .await
    .unwrap();

    let q = app.pending_question.as_ref().expect("new question stays");
    assert_eq!(q.question, "Second question?");
    assert!(!q.submitting, "the new question is not in flight");
    assert!(
        !app.chat.streaming,
        "stale response must not flip streaming"
    );

    // Session switch / run finalization also supersede an in-flight answer.
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    let stale_epoch = app.answer_epoch;
    let stale_identity = question_identity(&app);
    app.finalize_streaming();
    assert_ne!(app.answer_epoch, stale_epoch);
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: stale_epoch,
        identity: stale_identity,
        answer: "A".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "started".to_string(),
        }),
    })
    .await
    .unwrap();
    assert!(!app.chat.streaming, "answer for a finalized run discarded");
}

#[tokio::test]
async fn reused_permission_request_id_isolated_by_generation() {
    let forced_decisions = vec![
        PermissionDecisionKind::AllowOnce,
        PermissionDecisionKind::DenyOnce,
    ];
    let mut app = app_with_permission(forced_decisions.clone());
    let old_identity = question_identity(&app);
    let mut current_request =
        sample_permission_request("permission-session", "permission-request", forced_decisions);
    current_request.request_generation = "generation-current".to_string();
    app.pending_question = Some(ActiveQuestion::from_pending(
        "test:typed-permission-current".to_string(),
        "permission-session".to_string(),
        &PendingQuestion {
            has_pending_question: true,
            question: "Allow the current operation?".to_string(),
            options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
            allow_custom: false,
            tool_call_id: Some("permission-request".to_string()),
            tool_name: Some("Bash".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Permission),
            permission_request: Some(current_request),
            tool_arguments: Some(serde_json::json!({"command": "cargo test"})),
            proposed_file_change: None,
            tool_arguments_truncated: false,
        },
        String::new(),
    ));
    let current_identity = question_identity(&app);
    assert_eq!(old_identity.tool_call_id, current_identity.tool_call_id);
    assert_ne!(old_identity, current_identity);

    // Even if an integration bug failed to advance the local epoch, the
    // server generation in the identity independently rejects the delayed
    // response for the previous operation.
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: app.answer_epoch,
        identity: old_identity,
        answer: "Allow once".to_string(),
        result: Ok(AnswerSubmissionOutcome::Permission(
            PermissionDecisionResponse {
                success: true,
                replayed: true,
                auto_resume_status: None,
            },
        )),
    })
    .await
    .unwrap();

    assert_eq!(question_identity(&app), current_identity);
    assert!(app.pending_question.is_some());
}

/// A failed submit re-enables the modal (question kept, `submitting`
/// cleared so Enter can retry) and surfaces the error through the
/// notification overlay.
#[tokio::test]
async fn failed_submit_restores_question_and_notifies() {
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    app.chat.session_id = Some("sess-1".to_string());
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.pending_question.as_ref().unwrap().submitting);
    let identity = question_identity(&app);

    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: app.answer_epoch,
        identity,
        answer: "Approve".to_string(),
        result: Err(crate::api::RespondFailure::unavailable("boom")),
    })
    .await
    .unwrap();

    let q = app
        .pending_question
        .as_ref()
        .expect("question kept for retry");
    assert!(!q.submitting, "input re-enabled for retry");
    assert_eq!(q.error.as_deref(), Some("boom"));
    let last = app.notifications.last().expect("notified");
    assert_eq!(last.level, NoticeLevel::Error);
    assert!(last.text.contains("boom"));

    // And a retry dispatches again.
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.pending_question.as_ref().unwrap().submitting);
}

#[tokio::test]
async fn stale_answer_rejection_refreshes_the_authoritative_question() {
    let mut app = app_with_question(vec!["Old"]);
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.pending_question.as_mut().unwrap().submitting = true;
    let old_identity = question_identity(&app);

    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: app.answer_epoch,
        identity: old_identity.clone(),
        answer: "Old".to_string(),
        result: Err(crate::api::RespondFailure::rejected(
            reqwest::StatusCode::CONFLICT,
            "pending question changed".to_string(),
        )),
    })
    .await
    .unwrap();
    let refresh_epoch = app.answer_epoch;
    assert!(app.pending_question.as_ref().unwrap().submitting);

    app.handle_event(AppEvent::PendingQuestionRefreshed {
        session_id: "sess-1".to_string(),
        epoch: refresh_epoch,
        identity: old_identity,
        result: Ok(PendingQuestion {
            has_pending_question: true,
            question: "New question".to_string(),
            options: Some(vec!["New value".to_string()]),
            allow_custom: false,
            tool_call_id: Some("tool-2".to_string()),
            tool_name: Some("ConclusionWithOptions".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Clarification),
            ..PendingQuestion::default()
        }),
    })
    .await
    .unwrap();

    let question = app.pending_question.as_ref().unwrap();
    assert_eq!(question.tool_call_id.as_deref(), Some("tool-2"));
    assert_eq!(question.options, ["New value"]);
    assert!(!question.submitting);
}

#[tokio::test]
async fn consumed_answer_rejection_closes_the_stale_modal() {
    let mut app = app_with_question(vec!["Old"]);
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.pending_question.as_mut().unwrap().submitting = true;
    let identity = question_identity(&app);

    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: app.answer_epoch,
        identity: identity.clone(),
        answer: "Old".to_string(),
        result: Err(crate::api::RespondFailure::rejected(
            reqwest::StatusCode::BAD_REQUEST,
            "no pending question".to_string(),
        )),
    })
    .await
    .unwrap();
    let refresh_epoch = app.answer_epoch;

    app.handle_event(AppEvent::PendingQuestionRefreshed {
        session_id: "sess-1".to_string(),
        epoch: refresh_epoch,
        identity,
        result: Ok(PendingQuestion::default()),
    })
    .await
    .unwrap();

    assert!(app.pending_question.is_none());
    assert!(app.status_message.contains("no longer exists"));
}

/// Success preserves the pre-existing post-submit semantics: the modal
/// clears, and the `auto_resume_status` gate decides whether the spinner
/// stays on (`started`/`already_running` — the SSE stream opened for the
/// run is still attached) or streaming is finalized (any other status).
#[tokio::test]
async fn successful_submit_applies_auto_resume_gate() {
    // `started` → modal cleared, streaming on.
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    app.chat.session_id = Some("sess-1".to_string());
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    let identity = question_identity(&app);
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: app.answer_epoch,
        identity,
        answer: "Approve".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "started".to_string(),
        }),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_none(), "modal clears on success");
    assert!(app.chat.streaming, "resuming run keeps the spinner on");
    assert!(app.status_message.contains("resuming"));

    // `completed` (nothing resumed server-side) → modal cleared,
    // streaming finalized instead of spinning forever.
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    app.chat.session_id = Some("sess-1".to_string());
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    let identity = question_identity(&app);
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch: app.answer_epoch,
        identity,
        answer: "Approve".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "completed".to_string(),
        }),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_none());
    assert!(!app.chat.streaming, "non-resuming status must not spin");
}

#[tokio::test]
async fn connected_reconciliation_cannot_erase_in_flight_completed_answer() {
    let mut app = app_with_question(vec!["Approve"]);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.chat.streaming = true;
    app.pending_question.as_mut().unwrap().submitting = true;
    app.pending_reconcile_epoch = 9;
    let epoch = app.answer_epoch;
    let identity = question_identity(&app);

    app.handle_session_sse_event(SessionSseEvent::Connected {
        session_id: "sess-1".to_string(),
        stream_epoch: app.sse_epoch,
        reconnecting: false,
    })
    .unwrap();
    assert!(
        rx.try_recv().is_err(),
        "submitting handshake must not launch pending reconciliation"
    );

    // Even a response already queued by a racing request cannot clear the
    // modal or bump the answer epoch while the POST outcome owns it.
    app.handle_event(AppEvent::PendingQuestionReconciled {
        session_id: "sess-1".to_string(),
        epoch,
        reconcile_epoch: 9,
        result: Ok(PendingQuestion::default()),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_some());
    assert_eq!(app.answer_epoch, epoch);

    app.handle_event(AppEvent::AnswerSubmitted {
        epoch,
        identity,
        answer: "Approve".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "completed".to_string(),
        }),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_none());
    assert!(!app.chat.streaming);
    assert_eq!(app.status_message, "Answered: Approve (completed)");
}

#[tokio::test]
async fn legacy_question_cannot_submit_until_exact_identity_is_reconciled() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut sse_socket, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut sse_socket).await,
            "/api/v1/events/sess-legacy"
        );
        sse_socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: keep-alive\r\n\r\n",
                )
                .await
                .unwrap();
        sse_socket.flush().await.unwrap();

        let (mut respond_socket, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut respond_socket).await;
        assert!(request.starts_with("POST /api/v1/respond/sess-legacy "));
        assert!(
            request.contains(r#""expected_tool_call_id":"call-exact""#),
            "exact CAS identity missing from request: {request}"
        );
        assert!(
            request.contains(r#""response":"草稿🙂""#),
            "custom answer changed in request: {request}"
        );
        respond_test_http(
            &mut respond_socket,
            "application/json",
            r#"{"auto_resume_status":"completed"}"#,
        )
        .await;
    });

    let mut app = App::new(BambooClient::new(&base_url));
    app.chat.session_id = Some("sess-legacy".to_string());
    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "Legacy approval?".to_string(),
        options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
        tool_call_id: None,
        tool_name: None,
        allow_custom: true,
        source: None,
    })
    .unwrap();
    assert!(app.pending_question.as_ref().unwrap().identity_syncing);

    app.handle_question_key(key(KeyCode::Char('c')))
        .await
        .unwrap();
    for character in "草稿🙂".chars() {
        app.handle_question_key(key(KeyCode::Char(character)))
            .await
            .unwrap();
    }

    app.handle_question_key(key(KeyCode::Enter)).await.unwrap();
    let unresolved = app.pending_question.as_ref().unwrap();
    assert!(!unresolved.submitting);
    assert_eq!(unresolved.custom.as_deref(), Some("草稿🙂"));
    assert!(unresolved
        .error
        .as_deref()
        .is_some_and(|error| error.contains("not sent")));
    assert!(
        app.sse_task.is_none(),
        "no answer stream means no POST can start"
    );

    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.pending_reconcile_epoch = 7;
    let answer_epoch = app.answer_epoch;
    app.handle_event(AppEvent::PendingQuestionReconciled {
        session_id: "sess-legacy".to_string(),
        epoch: answer_epoch,
        reconcile_epoch: 7,
        result: Ok(PendingQuestion {
            has_pending_question: true,
            question: "Legacy approval?".to_string(),
            options: Some(vec!["Approve".to_string(), "Deny".to_string()]),
            allow_custom: true,
            tool_call_id: Some("call-exact".to_string()),
            tool_name: Some("ConclusionWithOptions".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Clarification),
            ..PendingQuestion::default()
        }),
    })
    .await
    .unwrap();

    let resolved = app.pending_question.as_ref().unwrap();
    assert_eq!(resolved.tool_call_id.as_deref(), Some("call-exact"));
    assert!(!resolved.identity_syncing);
    assert_eq!(resolved.custom.as_deref(), Some("草稿🙂"));
    app.submit_question(QuestionSubmission::Clarification("草稿🙂".to_string()));
    assert!(app.pending_question.as_ref().unwrap().submitting);
    assert!(app.sse_task.is_some());

    let submitted = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("answer result must return")
        .expect("event channel must stay open");
    app.handle_event(submitted).await.unwrap();
    assert!(app.pending_question.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn stopping_aborts_answer_waiting_for_sse_before_it_can_post() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let (sse_seen_tx, sse_seen_rx) = tokio::sync::oneshot::channel();
    let (release_sse_tx, release_sse_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut sse_socket, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut sse_socket).await,
            "/api/v1/events/sess-1"
        );
        sse_seen_tx.send(()).ok();
        release_sse_rx.await.unwrap();
        sse_socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: keep-alive\r\n\r\n",
                )
                .await
                .unwrap();
        sse_socket.flush().await.unwrap();

        let (mut stop_socket, _) = listener.accept().await.unwrap();
        let stop_path = read_test_http_path(&mut stop_socket).await;
        assert_eq!(stop_path, "/api/v1/stop/sess-1");
        respond_test_http(
            &mut stop_socket,
            "application/json",
            r#"{"status":"stopped"}"#,
        )
        .await;

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), listener.accept())
                .await
                .is_err(),
            "aborted answer task must not POST after SSE becomes ready"
        );
    });

    let mut app = app_with_question(vec!["Approve"]);
    app.client = BambooClient::new(&base_url);
    app.chat.streaming = true;
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);

    app.submit_question(QuestionSubmission::Clarification("Approve".to_string()));
    sse_seen_rx.await.unwrap();
    assert!(app.answer_task.is_some());
    assert!(app.pending_question.as_ref().unwrap().submitting);

    app.stop_streaming();
    assert!(
        app.answer_task.is_none(),
        "stop must abort the network task"
    );
    release_sse_tx.send(()).unwrap();

    let stop_finished = tokio::time::timeout(std::time::Duration::from_secs(5), event_rx.recv())
        .await
        .expect("stop result must return")
        .expect("event channel must stay open");
    assert!(matches!(
        &stop_finished,
        AppEvent::StopFinished {
            session_id,
            result: Ok(()),
            ..
        } if session_id == "sess-1"
    ));
    app.handle_event(stop_finished).await.unwrap();
    assert!(!app.chat.streaming);
    assert!(app.pending_question.is_none());
    server.await.unwrap();
}

/// While the POST is out, the modal renders the submitting state instead
/// of the interactive key hints.
#[test]
fn question_modal_shows_submitting_state() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = app_with_question(vec!["Approve", "Deny"]);
    app.pending_question.as_mut().unwrap().submitting = true;
    let backend = TestBackend::new(80, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| crate::ui::render(f, &app)).unwrap();

    let buf = terminal.backend().buffer().clone();
    let text: String = buf.content().iter().map(|c| c.symbol()).collect();
    assert!(
        text.contains("Submitting answer"),
        "submitting hint missing"
    );
    assert!(
        !text.contains("Enter answer"),
        "interactive hints must be hidden while in flight"
    );
}

#[test]
fn many_options_window_keeps_selection_visible() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let opts: Vec<String> = (1..=30).map(|n| format!("opt{n}")).collect();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let mut question = active_question(
        "sess-1",
        "Pick one".to_string(),
        Some(opts),
        "tool-1",
        false,
        "",
    );
    question.selected = 24; // "25. opt25", deep in the list
    app.pending_question = Some(question);

    let backend = TestBackend::new(80, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| crate::ui::render(f, &app)).unwrap();
    let buf = terminal.backend().buffer().clone();
    let text: String = buf.content().iter().map(|c| c.symbol()).collect();

    // The selected option is visible even though it's far down the list, and
    // an overflow marker indicates hidden options above.
    assert!(text.contains("opt25"), "selected option not in the window");
    assert!(text.contains("more"), "overflow marker missing");
}

#[tokio::test]
async fn mouse_click_submits_the_exact_option_value() {
    use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let options = (1..=30)
        .map(|index| format!("exact option {index}"))
        .collect::<Vec<_>>();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let (client, server) = spawn_answer_test_server("sess-1").await;
    app.client = client;
    app.chat.session_id = Some("sess-1".to_string());
    app.pending_question = Some(active_question(
        "sess-1",
        "Pick one".to_string(),
        Some(options),
        "tool-1",
        false,
        "",
    ));
    let backend = TestBackend::new(80, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let hitbox = *app
        .pending_question
        .as_ref()
        .unwrap()
        .option_hitboxes
        .borrow()
        .last()
        .unwrap();
    let expected = app.pending_question.as_ref().unwrap().options[hitbox.index].clone();
    let mouse = |kind| MouseEvent {
        kind,
        column: hitbox.x,
        row: hitbox.y,
        modifiers: KeyModifiers::empty(),
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left)));
    assert_eq!(
        app.pending_question.as_ref().unwrap().selected,
        0,
        "mouse-down must not recenter a long option window"
    );
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    app.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left)));

    let event = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event,
        AppEvent::AnswerSubmitted { answer, .. } if answer == expected
    ));
    server.await.unwrap();
}

fn bare_session(id: &str) -> SessionSummary {
    SessionSummary {
        id: id.into(),
        parent_session_id: None,
        project_id: None,
        title: String::new(),
        title_generated: true,
        model: String::new(),
        model_ref: None,
        provider: None,
        reasoning_effort: None,
        is_running: false,
        has_pending_question: false,
        running_child_count: 0,
        last_run_status: None,
        updated_at: None,
        message_count: 0,
        pinned: false,
        permission_mode: SessionPermissionMode::Default,
        bypass_permissions: false,
        plan_mode: None,
    }
}

async fn expect_selected_loop_get(
    listener: &tokio::net::TcpListener,
    encoded_id: &str,
) -> tokio::net::TcpStream {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut stream).await;
        let (headers, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            headers.lines().next().unwrap(),
            format!("GET /api/v1/sessions/{encoded_id}/loop HTTP/1.1")
        );
        assert!(headers
            .lines()
            .any(|line| line.eq_ignore_ascii_case("cache-control: no-store")));
        assert!(body.is_empty());
        stream
    })
    .await
    .expect("selected Session Loop GET")
}

async fn finish_selected_loop_get(app: &mut App, rx: &mut mpsc::UnboundedReceiver<AppEvent>) {
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("selected Session Loop response")
        .unwrap();
    assert!(matches!(
        event,
        AppEvent::SelectedSessionLoopStatusLoaded { .. }
    ));
    app.handle_event(event).await.unwrap();
}

#[tokio::test]
async fn selected_session_loop_status_key_queries_only_selected_row_and_renders() {
    use crossterm::event::KeyEventKind;
    use ratatui::backend::TestBackend;
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut app = App::new(BambooClient::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    )));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Sessions;
    app.connected = true;
    app.chat.session_id = Some("unchanged-chat".into());
    app.sessions.sessions = vec![bare_session("project/review"), bare_session("build")];
    app.sessions.sessions[0].title = "Deployment review".into();
    app.sessions.sessions[1].title = "Build check".into();
    app.sessions.total = 2;
    app.sessions.page_limit = 200;
    let chat_status = app.status_message.clone();

    let render = |app: &App, width: u16| {
        let height = if width == crate::ui::MIN_TERMINAL_WIDTH {
            crate::ui::MIN_TERMINAL_HEIGHT
        } else {
            40
        };
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| crate::ui::render(frame, app))
            .unwrap();
        terminal
            .backend()
            .buffer()
            .content()
            .chunks(usize::from(width))
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let initially = render(&app, 60);
    assert!(initially.contains("l loop status"), "{initially}");
    assert!(!initially.contains("Checking loop status"));
    app.handle_key(key(KeyCode::Char('l'))).await.unwrap();
    let mut first = expect_selected_loop_get(&listener, "project%2Freview").await;
    for width in [60, 80, 120] {
        assert!(render(&app, width).contains("Checking loop status…"));
    }
    for kind in [
        KeyEventKind::Press,
        KeyEventKind::Repeat,
        KeyEventKind::Release,
    ] {
        app.handle_key(KeyEvent::new_with_kind(
            KeyCode::Char('l'),
            KeyModifiers::empty(),
            kind,
        ))
        .await
        .unwrap();
    }
    respond_test_http(
            &mut first,
            "application/json",
            r#"{"session_id":"project/review","loop":{"state":"scheduled","next_fire_at":"2030-01-02T12:34:56Z","mode":"fixed","interval_seconds":90,"iteration":12,"prompt":"fixture prompt stays hidden"}}"#,
        )
        .await;
    finish_selected_loop_get(&mut app, &mut rx).await;
    for width in [60, 80, 120] {
        let frame = render(&app, width);
        for text in [
            "Selected · Loop scheduled · next 2030-01-02 12:34:56 UTC",
            "Fixed · every 90s · Iteration 12",
            "Deployment review",
            "Build check",
            "Enter open · d delete · r refresh · l loop status",
        ] {
            assert!(
                frame.contains(text),
                "{width} columns missing {text:?}\n{frame}"
            );
        }
        assert!(!frame.contains("fixture prompt stays hidden"));
        if width == 60 && std::env::var_os("BAMBOO_TUI_CAPTURE_SELECTED_SESSION_LOOP").is_some() {
            eprintln!("SELECTED SESSION LOOP PREVIEW\n{frame}\nEND SELECTED SESSION LOOP PREVIEW");
        }
    }

    app.handle_key(key(KeyCode::Down)).await.unwrap();
    assert!(app.selected_session_loop_status().is_none());
    app.set_keymap(
            Keymap::from_json(
                r#"{"bindings":[{"context":"sessions","action":"inspect-selected-session-loop","keys":["F8"]}]}"#,
            )
            .unwrap(),
            None,
        );
    assert!(render(&app, 60).contains("F8 loop status"));
    app.handle_key(key(KeyCode::Char('l'))).await.unwrap();
    assert!(app.selected_session_loop_status().is_none());
    app.handle_key(key(KeyCode::F(8))).await.unwrap();
    let mut second = expect_selected_loop_get(&listener, "build").await;
    respond_test_http(
            &mut second,
            "application/json",
            r#"{"session_id":"build","loop":{"state":"scheduled","next_fire_at":"2030-02-03T04:05:06Z","mode":"adaptive","interval_seconds":1200,"iteration":2,"next_wakeup_reason":"fixture reason stays hidden"}}"#,
        )
        .await;
    finish_selected_loop_get(&mut app, &mut rx).await;
    for width in [60, 80, 120] {
        let frame = render(&app, width);
        assert!(frame.contains("Loop scheduled · next 2030-02-03 04:05:06 UTC"));
        assert!(frame.contains("Adaptive · Iteration 2"), "{frame}");
        assert!(!frame.contains("every") && !frame.contains("fixture reason stays hidden"));
        assert!(!frame.contains("Iteration 12"));
    }

    app.handle_key(key(KeyCode::F(8))).await.unwrap();
    let mut legacy = expect_selected_loop_get(&listener, "build").await;
    respond_test_http(
        &mut legacy,
        "application/json",
        r#"{"session_id":"build","loop":{"state":"paused","next_fire_at":null}}"#,
    )
    .await;
    finish_selected_loop_get(&mut app, &mut rx).await;
    let frame = render(&app, 60);
    assert!(frame.contains("Selected · Loop paused"));
    assert!(!frame.contains("Adaptive") && !frame.contains("Iteration"));

    app.handle_key(key(KeyCode::F(8))).await.unwrap();
    let mut absent = expect_selected_loop_get(&listener, "build").await;
    respond_test_http(
        &mut absent,
        "application/json",
        r#"{"session_id":"build","loop":null}"#,
    )
    .await;
    finish_selected_loop_get(&mut app, &mut rx).await;
    assert!(render(&app, 60).contains("No session loop"));

    app.handle_key(key(KeyCode::F(8))).await.unwrap();
    let mut third = expect_selected_loop_get(&listener, "build").await;
    let body = "fixture error must remain hidden";
    third
        .write_all(
            format!(
                "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    third.shutdown().await.unwrap();
    finish_selected_loop_get(&mut app, &mut rx).await;
    let frame = render(&app, 60);
    assert!(frame.contains("Loop status unavailable"));
    assert!(!frame.contains(body));
    assert!(!frame.contains("No session loop"));

    assert_eq!(app.tab, Tab::Sessions);
    assert_eq!(app.sessions.selected_id(), Some("build"));
    assert_eq!(app.chat.session_id.as_deref(), Some("unchanged-chat"));
    assert_eq!(app.status_message, chat_status);
    assert!(app.chat.loop_watch.is_none());
    assert!(app.sse_task.is_none());
    assert!(app.opening_session_id.is_none());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), listener.accept())
            .await
            .is_err(),
        "unexpected extra Host request"
    );
}

#[tokio::test]
async fn selected_session_loop_status_discards_out_of_order_same_row_after_navigation() {
    use crossterm::event::{MouseEvent, MouseEventKind};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut app = App::new(BambooClient::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    )));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Sessions;
    app.sessions.sessions = vec![bare_session("first"), bare_session("second")];
    app.sessions.page_limit = 2;
    app.sessions.next_offset = Some(2);

    app.handle_key(key(KeyCode::Char('l'))).await.unwrap();
    let mut stale = expect_selected_loop_get(&listener, "first").await;
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    assert_eq!(app.sessions.selected_id(), Some("second"));
    assert!(app.selected_session_loop_status().is_none());
    app.handle_mouse(MouseEvent {
        kind: MouseEventKind::ScrollUp,
        column: 5,
        row: 6,
        modifiers: KeyModifiers::empty(),
    });
    assert_eq!(app.sessions.selected_id(), Some("first"));
    assert!(app.selected_session_loop_status().is_none());

    app.handle_key(key(KeyCode::Char('l'))).await.unwrap();
    let mut fresh = expect_selected_loop_get(&listener, "first").await;
    respond_test_http(
            &mut stale,
            "application/json",
            r#"{"session_id":"first","loop":{"state":"scheduled","mode":"fixed","interval_seconds":3600,"iteration":999}}"#,
        )
        .await;
    finish_selected_loop_get(&mut app, &mut rx).await;
    assert!(matches!(
        app.selected_session_loop_status(),
        Some(SessionListLoopStatus::Loading)
    ));
    respond_test_http(
            &mut fresh,
            "application/json",
            r#"{"session_id":"first","loop":{"state":"paused","next_fire_at":null,"mode":"adaptive","iteration":3}}"#,
        )
        .await;
    finish_selected_loop_get(&mut app, &mut rx).await;
    app.handle_key(key(KeyCode::Up)).await.unwrap();
    let confirmed = app.sessions.loop_lookup.take().unwrap();
    assert!(matches!(
        confirmed.status,
        SessionListLoopStatus::Available(Some(SessionLoopPreview {
            state: crate::api::SessionLoopPreviewState::Paused,
            next_fire_at: None,
            mode: Some(crate::api::SessionLoopPreviewMode::Adaptive),
            iteration: Some(3),
        }))
    ));

    // Exercise the real commands without initiating unrelated catalog requests.
    app.event_tx = None;
    for code in [KeyCode::Char('r'), KeyCode::Char(']'), KeyCode::Char('1')] {
        app.sessions.loop_lookup = Some(SessionLoopLookup {
            session_id: confirmed.session_id.clone(),
            status: SessionListLoopStatus::Available(None),
        });
        assert!(app.selected_session_loop_status().is_some());
        app.handle_key(key(code)).await.unwrap();
        assert!(
            app.sessions.loop_lookup.is_none(),
            "lookup survived {code:?}"
        );
    }
    assert_eq!(app.sessions.offset, 2);
    assert_eq!(app.tab, Tab::Chat);
}

#[tokio::test]
async fn loaded_event_applies_to_state_and_clears_loading() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.sessions.loading = true;
    app.handle_event(AppEvent::SessionsLoaded {
        observation_epoch: 1,
        result: Ok(ListSessionsEnvelope {
            sessions: vec![bare_session("s1")],
            total: 1,
            limit: 200,
            offset: 0,
            next_offset: None,
        }),
    })
    .await
    .unwrap();
    assert!(!app.sessions.loading, "loading flag must clear");
    assert_eq!(app.sessions.sessions.len(), 1);
    assert_eq!(app.sessions.total, 1);
    assert_eq!(app.sessions.page_limit, 200);
    assert!(app.sessions.next_offset.is_none());
    assert!(app.sessions.error.is_none());

    // Error result surfaces on the tab and clears loading.
    app.sessions.loading = true;
    app.handle_event(AppEvent::SessionsLoaded {
        observation_epoch: 2,
        result: Err("boom".into()),
    })
    .await
    .unwrap();
    assert!(!app.sessions.loading);
    assert_eq!(app.sessions.error.as_deref(), Some("boom"));
}

#[tokio::test]
async fn sessions_list_drops_an_older_response_that_finishes_last() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.sessions.loading = true;
    app.sessions.summary_observation_epoch = 2;

    app.handle_event(AppEvent::SessionsLoaded {
        observation_epoch: 2,
        result: Ok(ListSessionsEnvelope {
            sessions: vec![bare_session("new")],
            total: 1,
            limit: 200,
            offset: 0,
            next_offset: None,
        }),
    })
    .await
    .unwrap();
    app.handle_event(AppEvent::SessionsLoaded {
        observation_epoch: 1,
        result: Ok(ListSessionsEnvelope {
            sessions: vec![bare_session("stale")],
            total: 1,
            limit: 200,
            offset: 0,
            next_offset: None,
        }),
    })
    .await
    .unwrap();

    assert_eq!(app.sessions.sessions.len(), 1);
    assert_eq!(app.sessions.sessions[0].id, "new");
    assert_eq!(app.sessions.summary_observation_epoch, 2);
}

/// `]` advances to the next page only when the server reported one; `[`
/// steps back by a full page and clamps at 0. Selection resets on every
/// page change.
#[tokio::test]
async fn sessions_paging_keys_respect_next_offset_and_clamp() {
    let k = |c| KeyEvent::new(c, KeyModifiers::empty());
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Sessions;
    app.sessions.sessions = vec![bare_session("s1"), bare_session("s2")];
    app.sessions.selected = 1;
    app.sessions.total = 5;
    app.sessions.page_limit = 2;
    app.sessions.offset = 0;
    app.sessions.next_offset = Some(2);

    // No event_tx wired (tests construct App directly), so `load_tab_data`
    // is a no-op past the state mutation — enough to assert the key logic.
    app.handle_sessions_key(k(KeyCode::Char(']')))
        .await
        .unwrap();
    assert_eq!(app.sessions.offset, 2, "] advances by the reported page");
    assert_eq!(app.sessions.selected, 0, "selection resets on page change");

    // On the last page (`next_offset` is `None`), `]` is a no-op.
    app.sessions.next_offset = None;
    app.sessions.selected = 1;
    app.handle_sessions_key(k(KeyCode::Char(']')))
        .await
        .unwrap();
    assert_eq!(app.sessions.offset, 2, "] does nothing past the last page");
    assert_eq!(app.sessions.selected, 1, "no page change, no reset");

    // `[` steps back by a full page.
    app.handle_sessions_key(k(KeyCode::Char('[')))
        .await
        .unwrap();
    assert_eq!(app.sessions.offset, 0);
    assert_eq!(app.sessions.selected, 0);

    // Already at offset 0: `[` clamps and does not go negative (saturating).
    app.sessions.selected = 1;
    app.handle_sessions_key(k(KeyCode::Char('[')))
        .await
        .unwrap();
    assert_eq!(app.sessions.offset, 0);
    assert_eq!(
        app.sessions.selected, 1,
        "no page change at offset 0, no reset"
    );
}

/// `d` on the Sessions tab opens a confirmation modal instead of deleting
/// immediately; `Esc`/`n` cancel it without touching `event_tx`.
#[tokio::test]
async fn sessions_delete_opens_confirm_modal_and_cancel_clears_it() {
    let k = |c| KeyEvent::new(c, KeyModifiers::empty());
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Sessions;
    app.sessions.sessions = vec![bare_session("s1")];
    app.sessions.selected = 0;

    app.handle_key(k(KeyCode::Char('d'))).await.unwrap();
    assert_eq!(
        app.pending_delete.as_ref().map(|(id, _)| id.as_str()),
        Some("s1")
    );

    // While the modal is open, keys route to it — not tab switching.
    app.handle_key(k(KeyCode::Char('1'))).await.unwrap();
    assert_eq!(app.tab, Tab::Sessions, "digit must not switch tabs");
    assert!(app.pending_delete.is_some());

    app.handle_key(k(KeyCode::Esc)).await.unwrap();
    assert!(app.pending_delete.is_none(), "Esc cancels");
}

/// Confirming (`y`) clears the modal and posts the delete off the event
/// loop; without `run()` having wired `event_tx`, there's nothing to spawn
/// into, so this only asserts the modal itself is cleared synchronously.
#[tokio::test]
async fn sessions_delete_confirm_clears_modal() {
    let k = |c| KeyEvent::new(c, KeyModifiers::empty());
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.pending_delete = Some(("s1".to_string(), "My session".to_string()));
    app.handle_key(k(KeyCode::Char('y'))).await.unwrap();
    assert!(app.pending_delete.is_none());
}

#[tokio::test]
async fn successful_delete_of_active_session_resets_server_backed_chat_state() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("active".to_string());
    app.chat.project_id = Some("project-1".to_string());
    app.chat.model = "gpt-5".to_string();
    app.chat.provider = Some("openai".to_string());
    app.chat.messages.push(ChatMessage {
        id: "old-assistant".to_string(),
        role: MessageRole::Assistant,
        content: "old transcript".to_string(),
        tool_calls: Vec::new(),
        reasoning: None,
        sub_agents: Vec::new(),
        image_count: 0,
        terminal_status: None,
    });
    app.chat.current_response = "partial".to_string();
    app.chat.streaming = true;
    app.chat.textarea.input(key(KeyCode::Char('d')));
    app.deleting_session_id = Some("active".to_string());

    app.handle_event(AppEvent::SessionDeleted {
        session_id: "active".to_string(),
        result: Ok(()),
        session_picker_epoch: None,
    })
    .await
    .unwrap();

    assert!(app.deleting_session_id.is_none());
    assert!(app.chat.session_id.is_none());
    assert!(app.chat.messages.is_empty());
    assert!(app.chat.current_response.is_empty());
    assert!(!app.chat.streaming);
    assert_eq!(app.chat.model, "gpt-5");
    assert_eq!(app.chat.provider.as_deref(), Some("openai"));
    assert_eq!(app.chat.project_id.as_deref(), Some("project-1"));
    assert_eq!(app.chat.textarea.lines().join("\n"), "d");
    assert_eq!(
        app.status_message,
        "Session deleted — started a new session"
    );
}

#[tokio::test]
async fn successful_delete_of_opening_non_active_session_preserves_current_chat() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("active".to_string());
    app.chat.messages.push(ChatMessage {
        id: "keep-assistant".to_string(),
        role: MessageRole::Assistant,
        content: "keep transcript".to_string(),
        tool_calls: Vec::new(),
        reasoning: None,
        sub_agents: Vec::new(),
        image_count: 0,
        terminal_status: None,
    });
    app.opening_session_id = Some("delete-me".to_string());
    app.deleting_session_id = Some("delete-me".to_string());

    app.handle_event(AppEvent::SessionDeleted {
        session_id: "delete-me".to_string(),
        result: Ok(()),
        session_picker_epoch: None,
    })
    .await
    .unwrap();

    assert!(app.deleting_session_id.is_none());
    assert!(app.opening_session_id.is_none());
    assert_eq!(app.chat.session_id.as_deref(), Some("active"));
    assert_eq!(app.chat.messages[0].content, "keep transcript");

    app.handle_event(AppEvent::SessionOpened {
        session_id: "delete-me".to_string(),
        epoch: 0,
        result: Ok(opened(vec![asst_msg("must stay stale")])),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("active"));
    assert_eq!(app.chat.messages[0].content, "keep transcript");
}

#[tokio::test]
async fn active_session_delete_is_blocked_while_chat_is_streaming() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("active".to_string());
    app.chat.streaming = true;
    app.pending_delete = Some(("active".to_string(), "Active".to_string()));
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);

    app.handle_delete_confirm_key(key(KeyCode::Enter))
        .await
        .unwrap();

    assert!(app.pending_delete.is_none());
    assert!(app.deleting_session_id.is_none());
    assert!(event_rx.try_recv().is_err());
    assert!(app.status_message.contains("Stop the active run"));
}

#[tokio::test]
async fn enter_keeps_draft_while_active_session_delete_is_in_flight() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("active".to_string());
    app.deleting_session_id = Some("active".to_string());
    for character in "keep me".chars() {
        app.chat.textarea.input(key(KeyCode::Char(character)));
    }

    app.handle_chat_key(key(KeyCode::Enter)).await.unwrap();

    assert_eq!(app.chat.textarea.lines().join("\n"), "keep me");
    assert!(app.chat.messages.is_empty());
    assert!(!app.chat.streaming);
    assert_eq!(
        app.status_message,
        "Session is being deleted — message kept as draft"
    );
}

/// Help stays suppressed over a modal, while Ctrl+L deliberately opens a
/// topmost full-value inspector without destroying the underlying state.
#[tokio::test]
async fn help_is_suppressed_but_full_log_opens_over_a_modal() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.pending_delete = Some(("s1".to_string(), "My session".to_string()));

    app.handle_key(KeyEvent::new(KeyCode::F(1), KeyModifiers::empty()))
        .await
        .unwrap();
    assert!(!app.help_visible, "F1 must not open help over a modal");
    assert!(app.pending_delete.is_some(), "the modal must stay open");

    app.handle_key(KeyEvent::new(KeyCode::Char('l'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(
        app.notifications_visible,
        "Ctrl+L must expose full clipped values over a modal"
    );
    assert!(app.pending_delete.is_some(), "the modal must stay open");

    use ratatui::backend::TestBackend;
    let backend = TestBackend::new(60, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(text.contains("delete session id"));
    assert!(text.contains("s1"));
    assert!(text.contains(&format!(
        "{} close",
        app.key_hint(ActionContext::Notifications, ActionId::Cancel)
    )));

    app.handle_event(AppEvent::Key(key(KeyCode::Esc)))
        .await
        .unwrap();
    assert!(!app.notifications_visible);
    assert!(app.pending_delete.is_some());
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(text.contains("Delete session?"));
}

#[tokio::test]
async fn ctrl_c_preempts_help_and_full_log() {
    for full_log in [false, true] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.help_visible = !full_log;
        app.notifications_visible = full_log;
        app.handle_event(AppEvent::Key(KeyEvent::new(
            KeyCode::Char('c'),
            KeyModifiers::CONTROL,
        )))
        .await
        .unwrap();
        assert!(!app.running, "overlay must not trap Ctrl+C");
    }
}

#[tokio::test]
async fn too_small_screen_ctrl_c_quits_once_even_with_hidden_streaming_overlay() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.help_visible = true;
    app.handle_event(AppEvent::Resize(50, 15)).await.unwrap();
    app.handle_event(AppEvent::Key(KeyEvent::new_with_kind(
        KeyCode::Char('c'),
        KeyModifiers::CONTROL,
        KeyEventKind::Repeat,
    )))
    .await
    .unwrap();
    assert!(app.running, "held-key repeat must not quit the TUI");
    app.handle_event(AppEvent::Key(KeyEvent::new(
        KeyCode::Char('c'),
        KeyModifiers::CONTROL,
    )))
    .await
    .unwrap();
    assert!(!app.running);
}

#[test]
fn asynchronous_question_owns_mouse_over_hidden_help() {
    use crossterm::event::{MouseEvent, MouseEventKind};

    let mut app = app_with_question(vec!["One", "Two", "Three"]);
    app.help_visible = true;
    app.help_max_scroll.set(20);
    app.handle_mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: 0,
        row: 0,
        modifiers: KeyModifiers::empty(),
    });
    assert_eq!(app.pending_question.as_ref().unwrap().selected, 2);
    assert_eq!(app.help_scroll, 0, "hidden help must not consume the wheel");
}

#[test]
fn mouse_wheel_scrolls_chat() {
    use crossterm::event::{MouseEvent, MouseEventKind};
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;
    app.chat.scroll_offset = 10;
    app.chat.auto_scroll = false;
    // Simulates a render having already established the bound (a real
    // frame always renders before the first input is handled).
    app.chat.max_scroll.set(50);
    let ev = |k| MouseEvent {
        kind: k,
        column: 0,
        row: 0,
        modifiers: crossterm::event::KeyModifiers::empty(),
    };
    app.handle_mouse(ev(MouseEventKind::ScrollUp));
    assert_eq!(app.chat.scroll_offset, 7);
    assert!(!app.chat.auto_scroll);
    app.handle_mouse(ev(MouseEventKind::ScrollDown));
    assert_eq!(app.chat.scroll_offset, 10);
}

#[tokio::test]
async fn below_minimum_size_blocks_input_but_keeps_background_state_live() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;
    app.handle_event(AppEvent::Resize(50, 15)).await.unwrap();

    app.handle_event(AppEvent::Key(key(KeyCode::Char('3'))))
        .await
        .unwrap();
    assert_eq!(app.tab, Tab::Chat);
    assert_eq!(app.chat.textarea.lines().join("\n"), "");

    app.handle_event(AppEvent::ActionDone {
        outcome: Err("background failure remains visible".to_string()),
        reload_tab: false,
        session_picker_epoch: None,
    })
    .await
    .unwrap();
    assert_eq!(app.status_message, "background failure remains visible");
    assert_eq!(app.notifications.len(), 1);
}

/// Scrolling down is clamped to `max_scroll` (set by the render function
/// each frame): repeated wheel/PageDown input past the bottom must not
/// overshoot into a dead zone before the view moves back up.
#[test]
fn chat_scroll_down_clamps_to_max_scroll() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;
    app.chat.max_scroll.set(5);

    for _ in 0..50 {
        app.chat_scroll_down(3);
    }
    assert_eq!(
        app.chat.scroll_offset, 5,
        "scrolling down must clamp at max_scroll, not grow unbounded"
    );

    // One scroll-up action must immediately move the view (not be
    // swallowed catching up from an overshot offset). Plain `k` now
    // belongs to the always-editable composer.
    app.chat_scroll_up(3);
    assert_eq!(app.chat.scroll_offset, 2);
}

#[test]
fn schedule_form_cycles_and_validates() {
    use crate::schedule_form::ScheduleTriggerKind;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    fn k(c: KeyCode) -> KeyEvent {
        KeyEvent::new(c, KeyModifiers::empty())
    }

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.schedule_form = Some(ScheduleForm::default());

    // Type into the name field, then Tab to the trigger selector.
    app.handle_schedule_form_key(k(KeyCode::Char('h')));
    app.handle_schedule_form_key(k(KeyCode::Char('i')));
    assert_eq!(app.schedule_form.as_ref().unwrap().name, "hi");
    app.handle_schedule_form_key(k(KeyCode::Tab));
    assert_eq!(app.schedule_form.as_ref().unwrap().field, 1);
    for expected in [
        ScheduleTriggerKind::Once,
        ScheduleTriggerKind::Interval,
        ScheduleTriggerKind::Daily,
        ScheduleTriggerKind::Weekly,
        ScheduleTriggerKind::Monthly,
        ScheduleTriggerKind::Cron,
    ] {
        app.handle_schedule_form_key(k(KeyCode::Right));
        assert_eq!(app.schedule_form.as_ref().unwrap().trigger, expected);
    }
    app.handle_schedule_form_key(k(KeyCode::Left));
    assert_eq!(
        app.schedule_form.as_ref().unwrap().trigger,
        ScheduleTriggerKind::Monthly
    );
    assert_eq!(app.schedule_form.as_ref().unwrap().name, "hi");

    // Enter with empty cron/prompt does NOT submit (form stays open).
    app.handle_schedule_form_key(k(KeyCode::Enter));
    assert!(
        app.schedule_form.is_some(),
        "incomplete form must not submit"
    );

    // Esc cancels.
    app.handle_schedule_form_key(k(KeyCode::Esc));
    assert!(app.schedule_form.is_none());
}

/// Regression: while the form is open, `handle_key` must route Tab and the
/// 1-6 digit keys to the form instead of switching app tabs (cron
/// expressions are full of digits, Tab moves between fields).
#[tokio::test]
async fn schedule_form_captures_keys_through_handle_key() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let k = |c| KeyEvent::new(c, KeyModifiers::empty());

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Schedules;
    app.handle_key(k(KeyCode::Char('n'))).await.unwrap();
    assert!(app.schedule_form.is_some(), "`n` opens the form");

    // A digit must be typed into the focused field, not switch to tab N.
    app.handle_key(k(KeyCode::Char('1'))).await.unwrap();
    assert_eq!(app.tab, Tab::Schedules, "digit must not switch tabs");
    assert_eq!(app.schedule_form.as_ref().unwrap().name, "1");

    // Tab must advance the form field, not switch app tab.
    app.handle_key(k(KeyCode::Tab)).await.unwrap();
    assert_eq!(app.tab, Tab::Schedules, "Tab must not switch tabs");
    assert_eq!(app.schedule_form.as_ref().unwrap().field, 1);
}

#[tokio::test]
async fn schedule_run_now_shows_an_unconfirmed_outcome_without_resubmitting() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut socket).await;
        assert_eq!(
            request.lines().next(),
            Some("POST /api/v1/schedules/review/run HTTP/1.1")
        );
        socket
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        socket.shutdown().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    });

    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    app.schedules.schedules.push(Schedule::from_view(
        serde_json::from_value(serde_json::json!({"id":"review","name":"Review"})).unwrap(),
    ));
    app.handle_key(key(KeyCode::Char('r'))).await.unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(outcome).await.unwrap();
    assert_eq!(
        app.status_message,
        "Could not confirm Run Now. Check Recent runs before trying again."
    );
    let notice = app.notifications.last().unwrap();
    assert_eq!(notice.text, app.status_message);
    assert!(matches!(notice.level, NoticeLevel::Error));
    assert_eq!(app.schedules.schedules[app.schedules.selected].id, "review");
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_form_posts_weekly_schedule_from_keyboard_input() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut socket).await;
        let (headers, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            headers.lines().next(),
            Some("POST /api/v1/schedules HTTP/1.1")
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            serde_json::json!({
                "name": "Study",
                "trigger": {
                    "type": "weekly", "weekdays": ["mon", "fri"],
                    "hour": 8, "minute": 30, "second": 0,
                },
                "timezone": "UTC",
                "enabled": true,
                "run_config": {"task_message": "Check the log", "auto_execute": true},
            })
        );
        respond_test_http(&mut socket, "application/json", "{}").await;
    });

    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    app.handle_key(key(KeyCode::Char('n'))).await.unwrap();
    for character in "Study".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    app.handle_key(key(KeyCode::Tab)).await.unwrap();
    for _ in 0..4 {
        app.handle_key(key(KeyCode::Right)).await.unwrap();
    }
    for input in ["08:30", "Mon,Fri", "Check the log"] {
        app.handle_key(key(KeyCode::Tab)).await.unwrap();
        for character in input.chars() {
            app.handle_key(key(KeyCode::Char(character))).await.unwrap();
        }
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();

    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event,
        AppEvent::ActionDone {
            outcome: Ok(_),
            reload_tab: true,
            ..
        }
    ));
    assert!(app.schedule_form.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_form_previews_and_posts_the_same_once_utc_instant() {
    use chrono::Datelike;

    const LATE_PICKUP: &str = "If picked up late, the Host can run it once.";
    const NAME: &str = "Deployment review";
    const PROMPT: &str = "Review the deployment report";
    const PROJECT_ID: &str = "project-release";

    async fn type_field(app: &mut App, text: &str) {
        for character in text.chars() {
            app.handle_key(key(KeyCode::Char(character))).await.unwrap();
        }
    }

    let year = Utc::now().year();
    let past = format!("{}-12-31T23:30:00Z", year - 1);
    let local = format!("{}-12-31T23:30:00.123456789-02:00", year + 1);
    let utc_at = format!("{}-01-01T01:30:00.123456789Z", year + 2);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut app = App::new(BambooClient::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    )));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    let mut selected = bare_session("selected-session");
    selected.project_id = Some(PROJECT_ID.into());
    app.sessions.sessions.push(selected);

    app.handle_key(key(KeyCode::Char('n'))).await.unwrap();
    let cron = schedule_editor_preview_at_width(&app, "ONCE_CREATE", "CRON", 60);
    assert!(!cron.contains("UTC trigger"));
    assert!(!cron.contains(LATE_PICKUP));
    type_field(&mut app, NAME).await;
    app.handle_key(key(KeyCode::Tab)).await.unwrap();
    app.handle_key(key(KeyCode::Right)).await.unwrap();
    app.handle_key(key(KeyCode::Tab)).await.unwrap();
    type_field(&mut app, &past).await;
    app.handle_key(key(KeyCode::Tab)).await.unwrap();
    type_field(&mut app, PROMPT).await;
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert_eq!(
        app.schedule_form.as_ref().unwrap().error.as_deref(),
        Some("Once must be scheduled for a future time")
    );
    let expired = schedule_editor_preview_at_width(&app, "ONCE_CREATE", "PAST", 60);
    assert!(!expired.contains("UTC trigger"));
    assert!(expired.contains(LATE_PICKUP));
    app.handle_key(KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT))
        .await
        .unwrap();
    for _ in past.chars() {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    type_field(&mut app, &local).await;
    for width in [60, 120] {
        let preview = schedule_editor_preview_at_width(&app, "ONCE_CREATE", "READY", width);
        for expected in [
            "Run at",
            local.as_str(),
            &format!("UTC trigger  {utc_at}"),
            LATE_PICKUP,
            "Enter create",
            "Esc cancel",
        ] {
            assert!(
                preview.contains(expected),
                "{width} columns missing {expected:?}\n{preview}"
            );
        }
    }

    // Invalid typed input hides a previously visible preview immediately.
    app.handle_key(key(KeyCode::Char('x'))).await.unwrap();
    let invalid = schedule_editor_preview_at_width(&app, "ONCE_CREATE", "INVALID", 60);
    assert!(!invalid.contains("UTC trigger"));
    assert!(invalid.contains(LATE_PICKUP));
    app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err(),
        "preview and invalid/past input should send no request"
    );

    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let request = tokio::time::timeout(Duration::from_secs(5), read_test_http_request(&mut socket))
        .await
        .unwrap();
    let (headers, body) = request.split_once("\r\n\r\n").unwrap();
    assert_eq!(
        headers.lines().next(),
        Some("POST /api/v1/schedules HTTP/1.1")
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(body).unwrap(),
        serde_json::json!({
            "name": NAME,
            "trigger": {"type": "once", "at": utc_at},
            "enabled": true,
            "run_config": {"project_id": PROJECT_ID, "task_message": PROMPT, "auto_execute": true},
        })
    );
    respond_test_http(&mut socket, "application/json", "{}").await;
    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event,
        AppEvent::ActionDone { outcome: Ok(ref note), reload_tab: true, .. }
            if note == "Schedule created"
    ));
    assert!(app.schedule_form.is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err(),
        "save should issue a single create request before catalog refresh"
    );
}

fn schedule_rename_preview(app: &App, phase: &str) -> String {
    schedule_editor_preview(app, "RENAME", phase)
}

fn schedule_editor_preview(app: &App, editor: &str, phase: &str) -> String {
    schedule_editor_preview_at_width(app, editor, phase, 60)
}

fn schedule_editor_preview_at_width(app: &App, editor: &str, phase: &str, width: u16) -> String {
    use ratatui::backend::TestBackend;

    let mut terminal = Terminal::new(TestBackend::new(width, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .chunks(usize::from(width))
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n");
    if width == 60 && std::env::var_os(format!("BAMBOO_TUI_CAPTURE_SCHEDULE_{editor}")).is_some() {
        eprintln!(
            "SCHEDULE {editor} {phase} PREVIEW\n{text}\nEND SCHEDULE {editor} {phase} PREVIEW"
        );
    }
    text
}

#[tokio::test]
async fn schedule_rename_uses_the_dedicated_keyboard_path_and_fences_catalogs() {
    use tokio::sync::oneshot;

    const ID: &str = "ship/review?weekly";
    const ORIGINAL: &str = r#"{"schedules":[
            {"id":"ship/review?weekly","name":"Weekly review","enabled":true,
             "trigger":{"type":"interval","every_seconds":90},
             "state":{"next_fire_at":"2028-01-26T09:10:00Z"},
             "run_config":{"task_message":"Check the release"}},
            {"id":"other","name":"Weekly review","enabled":false}
        ]}"#;
    let confirmed_catalog = ORIGINAL.replacen("Weekly review", "Weekly plan", 1);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let (old_seen, old_started) = oneshot::channel();
    let (rename_seen, rename_started) = oneshot::channel();
    let (allow_rename, wait_rename) = oneshot::channel();
    let (allow_fresh, wait_fresh) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut initial, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut initial).await, "/api/v1/schedules");
        respond_test_http(&mut initial, "application/json", ORIGINAL).await;

        let (mut stale, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut stale).await, "/api/v1/schedules");
        old_seen.send(()).unwrap();
        let (mut patch, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut patch).await;
        let (headers, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            headers.lines().next(),
            Some("PATCH /api/v1/schedules/ship%2Freview%3Fweekly/name HTTP/1.1")
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            serde_json::json!({"name": "Weekly plan"})
        );
        rename_seen.send(()).unwrap();
        wait_rename.await.unwrap();
        respond_test_http(
            &mut patch,
            "application/json",
            r#"{"id":"ship/review?weekly","name":"Weekly plan"}"#,
        )
        .await;

        let (mut fresh, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut fresh).await.lines().next(),
            Some("GET /api/v1/schedules HTTP/1.1")
        );
        respond_test_http(&mut stale, "application/json", ORIGINAL).await;
        wait_fresh.await.unwrap();
        respond_test_http(&mut fresh, "application/json", &confirmed_catalog).await;
    });

    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Mcp;
    app.set_keymap(
        Keymap::from_json(
            r#"{"bindings":[{"context":"schedules","action":"rename-schedule","keys":["/"]}]}"#,
        )
        .unwrap(),
        None,
    );
    let budget = Duration::from_secs(5);
    async fn event(rx: &mut mpsc::UnboundedReceiver<AppEvent>) -> AppEvent {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
    }
    app.handle_key(key(KeyCode::Char('4'))).await.unwrap();
    app.handle_event(event(&mut rx).await).await.unwrap();
    let next_run = app.schedules.schedules[0].next_run;
    app.handle_key(key(KeyCode::Char('e'))).await.unwrap();
    assert!(app.schedule_rename.is_none());
    app.handle_key(key(KeyCode::Char('4'))).await.unwrap();
    tokio::time::timeout(budget, old_started)
        .await
        .unwrap()
        .unwrap();

    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    assert_eq!(app.schedule_rename.as_ref().unwrap().draft, "Weekly review");
    for _ in 0.."review".len() {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for character in "plan  ".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    let before = schedule_rename_preview(&app, "EDITING");
    assert!(before.contains("Rename schedule") && before.contains("Name: Weekly plan"));
    assert!(before.contains("Enter save") && before.contains("Esc cancel"));
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    tokio::time::timeout(budget, rename_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_event(AppEvent::ScheduleRenameFinished {
        generation: app.rename_update.generation,
        schedule_id: "other".into(),
        result: Ok("Weekly plan".into()),
    })
    .await
    .unwrap();
    assert!(app.schedule_rename_is_saving());
    assert_eq!(
        app.schedules.schedules[0].name.as_deref(),
        Some("Weekly review")
    );
    assert!(schedule_rename_preview(&app, "PENDING").contains("Saving…"));

    allow_rename.send(()).unwrap();
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert!(app.schedule_rename.is_none());
    let assert_saved = |app: &App| {
        let selected = &app.schedules.schedules[app.schedules.selected];
        assert_eq!(selected.id, ID);
        assert_eq!(selected.name.as_deref(), Some("Weekly plan"));
        assert_eq!(selected.enabled, Some(true));
        assert_eq!(selected.next_run, next_run);
        assert_eq!(selected.prompt.as_deref(), Some("Check the release"));
        assert_eq!(
            app.schedules.schedules[1].name.as_deref(),
            Some("Weekly review")
        );
    };
    assert_saved(&app);
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert_saved(&app);
    allow_fresh.send(()).unwrap();
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert_saved(&app);
    assert!(schedule_rename_preview(&app, "SAVED").contains("Weekly plan"));
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_rename_keeps_the_draft_on_an_older_host() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut stream).await.lines().next(),
            Some("PATCH /api/v1/schedules/selected/name HTTP/1.1")
        );
        stream
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(120), listener.accept())
                .await
                .is_err(),
            "the older Host received a second request"
        );
    });
    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    let view = serde_json::from_str(r#"{"id":"selected","name":"Original"}"#).unwrap();
    app.schedules.schedules = vec![Schedule::from_view(view)];
    app.handle_key(key(KeyCode::Char('e'))).await.unwrap();
    for _ in 0.."Original".len() {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let rename = app.schedule_rename.as_ref().unwrap();
    assert_eq!(rename.error.as_deref(), Some("Enter a schedule name"));
    assert!(!app.schedule_rename_is_saving());
    for character in "New title".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(event).await.unwrap();
    let rename = app.schedule_rename.as_ref().unwrap();
    assert_eq!(rename.draft, "New title");
    assert_eq!(
        rename.error.as_deref(),
        Some("Renaming requires a newer Host")
    );
    assert!(!app.schedule_rename_is_saving());
    let visible = schedule_rename_preview(&app, "UNSUPPORTED");
    assert!(visible.contains("Name: New title"));
    assert!(visible.contains("Renaming requires a newer Host"));
    assert_eq!(app.schedules.schedules[0].name.as_deref(), Some("Original"));
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.schedule_rename.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_rename_closes_on_a_session_switch_and_reconciles_an_inflight_save() {
    let client = BambooClient::new("http://127.0.0.1:0");
    for submitted in [false, true] {
        let mut app = schedule_run_session_test_app(client.clone());
        app.handle_key(key(KeyCode::Char('e'))).await.unwrap();
        assert!(app.schedule_rename.is_some());
        let schedule_id = app.schedules.schedules[0].id.clone();
        if submitted {
            app.rename_update = ScheduleUpdate {
                generation: 2,
                pending: Some((schedule_id.clone(), "Saved after switching".into())),
            };
        }

        app.handle_event(AppEvent::SessionDeleted {
            session_id: "current-session".into(),
            result: Ok(()),
            session_picker_epoch: None,
        })
        .await
        .unwrap();
        assert_eq!(app.tab, Tab::Chat);
        assert!(app.schedule_rename.is_none());
        assert_eq!(app.schedule_rename_is_saving(), submitted);
        let chat_status = app.status_message.clone();
        for (generation, title) in [(1, "Earlier rename"), (2, "Saved after switching")] {
            app.handle_event(AppEvent::ScheduleRenameFinished {
                generation,
                schedule_id: schedule_id.clone(),
                result: Ok(title.into()),
            })
            .await
            .unwrap();
        }
        assert_eq!(
            app.schedules.schedules[0].name.as_deref() == Some("Saved after switching"),
            submitted
        );
        assert_eq!(app.status_message, chat_status);
        assert!(app.schedule_rename.is_none());
        assert!(!app.schedule_rename_is_saving());
    }
}

#[tokio::test]
async fn schedule_prompt_editor_saves_exact_multiline_text_and_fences_catalogs() {
    use tokio::sync::oneshot;

    const ID: &str = "release-review";
    const SAVED: &str = "  Draft 🧭  \ncheck release\n";
    const EDITED: &str = "  Draft 🧭  \ncheck release\n下一步 🧪\n";
    let catalog = |task_message: &str| {
        serde_json::json!({"schedules": [
            {"id": ID, "name": "Release review", "enabled": false,
                "trigger": {"type": "interval", "every_seconds": 90},
                "state": {"next_fire_at": "2028-01-26T09:10:00Z"},
                "run_config": {"task_message": task_message}},
            {"id": "workflow", "name": "Workflow schedule",
                "trigger": {"type": "once"}, "run_config": {
                    "workflow_target": {"workflow_id": "review", "revision": 1, "args": {}},
                    "task_message": "Old compatibility prompt"
                }},
        ]})
        .to_string()
    };
    let original = catalog(SAVED);
    let confirmed = catalog(EDITED);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let (stale_seen, stale_started) = oneshot::channel();
    let (patch_seen, patch_started) = oneshot::channel();
    let (allow_patch, wait_patch) = oneshot::channel();
    let (allow_fresh, wait_fresh) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut initial, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut initial).await, "/api/v1/schedules");
        respond_test_http(&mut initial, "application/json", &original).await;

        let (mut stale, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut stale).await, "/api/v1/schedules");
        stale_seen.send(()).unwrap();

        let (mut patch, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut patch).await;
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            head.lines().next(),
            Some("PATCH /api/v1/schedules/release-review/prompt HTTP/1.1")
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            serde_json::json!({"task_message": EDITED})
        );
        patch_seen.send(()).unwrap();
        wait_patch.await.unwrap();
        let response = serde_json::json!({"id": ID, "name": "Other name", "enabled": true,
                "trigger": {"type": "interval", "every_seconds": 120},
                "run_config": {"task_message": EDITED}});
        respond_test_http(&mut patch, "application/json", &response.to_string()).await;

        let (mut fresh, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut fresh).await, "/api/v1/schedules");
        respond_test_http(&mut stale, "application/json", &original).await;
        wait_fresh.await.unwrap();
        respond_test_http(&mut fresh, "application/json", &confirmed).await;
    });

    async fn event(rx: &mut mpsc::UnboundedReceiver<AppEvent>) -> AppEvent {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
    }
    let mut app = App::new(client.clone());
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx.clone());
    app.tab = Tab::Schedules;
    app.load_schedule_catalog(client.clone(), tx.clone());
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert!(schedule_editor_preview(&app, "PROMPT", "READY").contains("p edit prompt"));
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Char('p'))).await.unwrap();
    assert!(app.schedule_prompt.is_none());
    assert!(!schedule_editor_preview(&app, "PROMPT", "WORKFLOW").contains("edit prompt"));
    app.handle_key(key(KeyCode::Up)).await.unwrap();
    app.handle_key(key(KeyCode::Char('p'))).await.unwrap();
    let preview = schedule_editor_preview(&app, "PROMPT", "EDITING");
    assert!(preview.contains("Edit task prompt") && preview.contains("F2 save"));
    assert_eq!(
        app.schedule_prompt
            .as_ref()
            .unwrap()
            .textarea
            .lines()
            .join("\n"),
        SAVED
    );
    app.handle_event(AppEvent::Paste("下一步 🧪".into()))
        .await
        .unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(!app.schedule_prompt_is_saving());
    assert_eq!(
        app.schedule_prompt
            .as_ref()
            .unwrap()
            .textarea
            .lines()
            .join("\n"),
        EDITED
    );

    app.load_schedule_catalog(client, tx);
    let budget = Duration::from_secs(5);
    tokio::time::timeout(budget, stale_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::F(2))).await.unwrap();
    tokio::time::timeout(budget, patch_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_event(AppEvent::SchedulePromptFinished {
        generation: app.prompt_update.generation,
        schedule_id: "workflow".into(),
        result: Ok(EDITED.into()),
    })
    .await
    .unwrap();
    assert!(app.schedule_prompt_is_saving());
    assert!(schedule_editor_preview(&app, "PROMPT", "PENDING").contains("Saving…"));
    assert_eq!(app.schedules.schedules[0].prompt.as_deref(), Some(SAVED));

    allow_patch.send(()).unwrap();
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert!(app.schedule_prompt.is_none());
    let assert_saved = |app: &App| {
        let selected = &app.schedules.schedules[app.schedules.selected];
        assert_eq!(selected.id, ID);
        assert_eq!(selected.prompt.as_deref(), Some(EDITED));
        assert_eq!(selected.name.as_deref(), Some("Release review"));
        assert_eq!(selected.enabled, Some(false));
        assert_eq!(selected.interval_seconds, Some(90));
        assert_eq!(app.schedules.schedules[1].prompt, None);
    };
    assert_saved(&app);
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert_saved(&app);
    allow_fresh.send(()).unwrap();
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert_saved(&app);
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_prompt_editor_keeps_blank_input_local_and_escape_preserves_the_saved_task() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:1"));
    app.tab = Tab::Schedules;
    let view = serde_json::from_value(serde_json::json!({
        "id": "task", "name": "Task",
        "trigger": {"type": "once"}, "run_config": {"task_message": "  Keep 🧭\n "}
    }))
    .unwrap();
    app.schedules.schedules.push(Schedule::from_view(view));
    app.handle_key(key(KeyCode::Char('p'))).await.unwrap();
    let edit = app.schedule_prompt.as_mut().unwrap();
    edit.textarea = TextArea::new(vec!["  ".into(), " ".into()]);
    app.handle_key(key(KeyCode::F(2))).await.unwrap();
    assert!(!app.schedule_prompt_is_saving());
    assert_eq!(
        app.schedule_prompt.as_ref().unwrap().error.as_deref(),
        Some("Enter a task prompt")
    );
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.schedule_prompt.is_none());
    assert_eq!(
        app.schedules.schedules[0].prompt.as_deref(),
        Some("  Keep 🧭\n ")
    );
}

#[tokio::test]
async fn schedule_daily_time_edits_the_selected_clock_and_preserves_a_refused_draft() {
    use tokio::io::AsyncWriteExt;
    use tokio::sync::oneshot;

    const ORIGINAL: &str = r#"{
            "id":"daily/review","name":"Daily review","enabled":false,"timezone":"Asia/Shanghai",
            "trigger":{"type":"daily","hour":9,"minute":15},
            "run_config":{"task_message":"Review the report"},
            "state":{"next_fire_at":"2028-01-26T01:15:00Z"}
        }"#;
    const CONFIRMED: &str = r#"{
            "id":"daily/review","name":"Unrelated name","enabled":true,"timezone":"Asia/Shanghai",
            "trigger":{"type":"daily","hour":16,"minute":30,"second":45},
            "run_config":{"task_message":"Unrelated prompt"},
            "state":{"next_fire_at":"2028-01-26T08:30:45Z"}
        }"#;
    let time = ScheduleClockTime {
        hour: 16,
        minute: 30,
        second: 45,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let (catalog_seen, old_catalog_started) = oneshot::channel();
    let (seen, request_seen) = oneshot::channel();
    let (allow, resume) = oneshot::channel();
    let server = tokio::spawn(async move {
        let read_patch = |request: &str| {
            let (head, body) = request.split_once("\r\n\r\n").unwrap();
            assert_eq!(
                head.lines().next(),
                Some("PATCH /api/v1/schedules/daily%2Freview/daily-time HTTP/1.1")
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(body).unwrap(),
                serde_json::json!({"hour": 16, "minute": 30, "second": 45}),
            );
        };
        let (mut old_catalog, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut old_catalog).await,
            "/api/v1/schedules"
        );
        catalog_seen.send(()).unwrap();

        let (mut older_host, _) = listener.accept().await.unwrap();
        read_patch(&read_test_http_request(&mut older_host).await);
        older_host
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        older_host.shutdown().await.unwrap();

        let (mut patch, _) = listener.accept().await.unwrap();
        read_patch(&read_test_http_request(&mut patch).await);
        seen.send(()).unwrap();
        resume.await.unwrap();
        respond_test_http(&mut patch, "application/json", CONFIRMED).await;

        let (mut catalog, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut catalog).await, "/api/v1/schedules");
        respond_test_http(
            &mut old_catalog,
            "application/json",
            &format!(r#"{{"schedules":[{ORIGINAL}]}}"#),
        )
        .await;
        let mut updated: serde_json::Value = serde_json::from_str(ORIGINAL).unwrap();
        let confirmed: serde_json::Value = serde_json::from_str(CONFIRMED).unwrap();
        updated["trigger"] = confirmed["trigger"].clone();
        updated["state"] = confirmed["state"].clone();
        let catalog_body = serde_json::json!({"schedules": [updated, {
            "id":"interval","name":"Interval","trigger":{"type":"interval","every_seconds":60}
        }]})
        .to_string();
        respond_test_http(&mut catalog, "application/json", &catalog_body).await;
    });

    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx.clone());
    app.tab = Tab::Schedules;
    let original = Schedule::from_view(serde_json::from_str(ORIGINAL).unwrap());
    let interval = Schedule::from_view(
            serde_json::from_str(
                r#"{"id":"interval","name":"Interval","trigger":{"type":"interval","every_seconds":60}}"#,
            )
            .unwrap(),
        );
    app.schedules.schedules = vec![original.clone(), interval];

    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Char('c'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert!(!schedule_editor_preview(&app, "DAILY", "OTHER").contains("edit daily time"));
    app.handle_key(key(KeyCode::Up)).await.unwrap();
    assert!(schedule_editor_preview(&app, "DAILY", "READY").contains("c edit daily time"));
    app.handle_key(key(KeyCode::Char('c'))).await.unwrap();
    let opened = schedule_editor_preview(&app, "DAILY", "EDITING");
    assert!(opened.contains("Edit daily time") && opened.contains("Time: 09:15"));
    assert!(opened.contains("Time zone  Asia/Shanghai"));
    for _ in 0..5 {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for character in "25:00".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(!app.schedule_cadence_is_saving());
    assert_eq!(
        app.schedule_cadence.as_ref().unwrap().error.as_deref(),
        Some(SCHEDULE_CLOCK_INPUT_ERROR)
    );

    for _ in 0..5 {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for character in "16:30:45".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    let budget = Duration::from_secs(5);
    app.load_schedule_catalog(app.client.clone(), tx);
    tokio::time::timeout(budget, old_catalog_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let refused = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(refused).await.unwrap();
    let edit = app.schedule_cadence.as_ref().unwrap();
    assert_eq!(edit.draft, "16:30:45");
    assert_eq!(
        edit.error.as_deref(),
        Some("Editing Daily time requires a newer Host")
    );
    assert_eq!(app.schedules.schedules[0].daily_time, original.daily_time);

    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    tokio::time::timeout(budget, request_seen)
        .await
        .unwrap()
        .unwrap();
    assert!(schedule_editor_preview(&app, "DAILY", "PENDING").contains("Saving…"));
    app.handle_event(AppEvent::ScheduleCadenceFinished {
        generation: app.cadence_update.generation,
        schedule_id: "interval".into(),
        result: Err("Unrelated reply".into()),
    })
    .await
    .unwrap();
    assert!(app.schedule_cadence_is_saving());
    allow.send(()).unwrap();
    let saved = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(saved).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    let row = &app.schedules.schedules[0];
    assert_eq!(row.daily_time, Some(time));
    assert_eq!(row.timezone, original.timezone);
    assert_eq!(row.name, original.name);
    assert_eq!(row.enabled, Some(false));
    assert_eq!(row.prompt, original.prompt);
    assert_eq!(row.next_run, Some("2028-01-26T08:30:45Z".parse().unwrap()));
    assert_eq!(app.schedules.schedules[1].interval_seconds, Some(60));
    for _ in 0..2 {
        let catalog = tokio::time::timeout(budget, rx.recv())
            .await
            .unwrap()
            .unwrap();
        app.handle_event(catalog).await.unwrap();
        assert_eq!(app.schedules.schedules[0].daily_time, Some(time));
        assert_eq!(app.schedules.schedules[1].interval_seconds, Some(60));
    }
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_weekly_time_uses_the_confirmed_clock_and_retains_a_refused_draft() {
    use tokio::io::AsyncWriteExt;
    use tokio::sync::oneshot;

    const ID: &str = "weekly/review";
    const ZONE: &str = "America/Argentina/ComodRivadavia";
    let original = serde_json::json!({
        "id": ID, "name": "Weekly review", "enabled": false, "timezone": ZONE,
        "trigger": {"type": "weekly", "weekdays": ["thu", "mon", "thu"], "hour": 9, "minute": 15},
        "run_config": {"task_message": "Review the report"},
        "state": {"next_fire_at": "2028-01-27T12:15:00Z"},
    });
    let confirmed = serde_json::json!({
        "id": ID, "name": "Unrelated name", "enabled": true, "timezone": "Asia/Shanghai",
        "trigger": {"type": "weekly", "weekdays": ["fri", "mon", "fri"], "hour": 16, "minute": 30, "second": 45},
        "run_config": {"task_message": "Unrelated prompt"},
        "state": {"next_fire_at": "2028-01-28T08:30:45Z"},
    });
    let mut workflow = original.clone();
    workflow["id"] = serde_json::json!("workflow");
    workflow["run_config"] =
        serde_json::json!({"workflow_target": {"workflow_id": "weekly-workflow"}});
    let mut updated = original.clone();
    for key in ["trigger", "timezone", "state"] {
        updated[key] = confirmed[key].clone();
    }
    let stale_catalog =
        serde_json::json!({"schedules": [original.clone(), workflow.clone()]}).to_string();
    let catalog = serde_json::json!({"schedules": [updated, workflow.clone()]}).to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let (catalog_seen, catalog_started) = oneshot::channel();
    let (patch_seen, patch_started) = oneshot::channel();
    let (allow_save, wait_for_save) = oneshot::channel();
    let server = tokio::spawn(async move {
        let read_patch = |request: &str| {
            let (head, body) = request.split_once("\r\n\r\n").unwrap();
            assert_eq!(
                head.lines().next(),
                Some("PATCH /api/v1/schedules/weekly%2Freview/weekly-time HTTP/1.1")
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(body).unwrap(),
                serde_json::json!({"hour": 16, "minute": 30, "second": 45}),
            );
        };
        let (mut old_host, _) = listener.accept().await.unwrap();
        read_patch(&read_test_http_request(&mut old_host).await);
        old_host
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        old_host.shutdown().await.unwrap();

        let (mut old_list, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut old_list).await,
            "/api/v1/schedules"
        );
        catalog_seen.send(()).unwrap();

        let (mut patch, _) = listener.accept().await.unwrap();
        read_patch(&read_test_http_request(&mut patch).await);
        patch_seen.send(()).unwrap();
        wait_for_save.await.unwrap();
        respond_test_http(&mut patch, "application/json", &confirmed.to_string()).await;

        let (mut list, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut list).await, "/api/v1/schedules");
        respond_test_http(&mut old_list, "application/json", &stale_catalog).await;
        respond_test_http(&mut list, "application/json", &catalog).await;
    });
    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx.clone());
    app.tab = Tab::Schedules;
    let project = |value| Schedule::from_view(serde_json::from_value(value).unwrap());
    app.schedules.schedules = vec![project(original), project(workflow)];
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Char('w'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    app.handle_key(key(KeyCode::Up)).await.unwrap();
    app.handle_key(key(KeyCode::Char('c'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert!(schedule_editor_preview(&app, "WEEKLY", "READY").contains("w edit weekly time"));
    app.handle_key(key(KeyCode::Char('w'))).await.unwrap();
    for width in [60, 120] {
        let opened = schedule_editor_preview_at_width(&app, "WEEKLY", "EDITING", width);
        assert!(opened.contains("Edit weekly time"));
        assert!(opened.contains("Time: 09:15"));
        assert!(opened.contains("Weekdays  Mon, Thu"));
        assert!(opened.contains(&format!("Time zone  {ZONE}")));
    }
    for _ in 0..5 {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for character in "24:00".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(!app.schedule_cadence_is_saving());
    assert_eq!(
        app.schedule_cadence.as_ref().unwrap().error.as_deref(),
        Some(SCHEDULE_CLOCK_INPUT_ERROR)
    );
    for _ in 0..5 {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for character in "16:30:45".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    let budget = Duration::from_secs(5);
    async fn next_event(rx: &mut mpsc::UnboundedReceiver<AppEvent>) -> AppEvent {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    let edit = app.schedule_cadence.as_ref().unwrap();
    assert_eq!(edit.draft, "16:30:45");
    assert_eq!(
        edit.error.as_deref(),
        Some("Editing Weekly time requires a newer Host")
    );
    assert_eq!(
        app.schedules.schedules[0].clock_time(ScheduleClockKind::Weekly),
        ScheduleClockTime::new(9, 15, 0)
    );
    app.load_schedule_catalog(app.client.clone(), tx);
    tokio::time::timeout(budget, catalog_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    tokio::time::timeout(budget, patch_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_event(AppEvent::ScheduleCadenceFinished {
        generation: app.cadence_update.generation.wrapping_sub(1),
        schedule_id: ID.into(),
        result: Err("Stale result".into()),
    })
    .await
    .unwrap();
    assert!(app.schedule_cadence_is_saving());
    assert!(schedule_editor_preview(&app, "WEEKLY", "PENDING").contains("Saving…"));
    allow_save.send(()).unwrap();
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert_eq!(app.status_message, "Weekly schedule time saved");
    let assert_saved = |app: &App| {
        let schedule = &app.schedules.schedules[0];
        let weekly = schedule.weekly_time.as_ref().unwrap();
        assert_eq!(schedule.id, ID);
        assert_eq!(Some(weekly.time), ScheduleClockTime::new(16, 30, 45));
        assert_eq!(
            weekly.weekdays,
            [
                ScheduleWeekdayReq::Fri,
                ScheduleWeekdayReq::Mon,
                ScheduleWeekdayReq::Fri
            ]
        );
        assert_eq!(schedule.timezone.as_deref(), Some("Asia/Shanghai"));
        assert_eq!(
            schedule.next_run,
            Some("2028-01-28T08:30:45Z".parse().unwrap())
        );
        assert_eq!(schedule.name.as_deref(), Some("Weekly review"));
        assert_eq!(schedule.prompt.as_deref(), Some("Review the report"));
        assert_eq!(schedule.enabled, Some(false));
        assert!(app.schedules.schedules[1].weekly_time.is_none());
    };
    assert_saved(&app);
    for width in [60, 120] {
        let saved = schedule_editor_preview_at_width(&app, "WEEKLY", "SAVED", width);
        assert!(saved.contains("Weekly Mon, Fri at 16:30:45 Asia/Shanghai"));
        assert!(!saved.contains("Edit weekly time"));
    }
    for _ in 0..2 {
        app.handle_event(next_event(&mut rx).await).await.unwrap();
        assert_saved(&app);
    }
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_monthly_time_shows_all_saved_days_and_retains_a_refused_draft() {
    use tokio::io::AsyncWriteExt;

    const ID: &str = "monthly/review";
    const ZONE: &str = "America/Argentina/ComodRivadavia";
    let days: Vec<u8> = std::iter::once(31).chain((1..=31).step_by(2)).collect();
    let original = serde_json::json!({
        "id": ID, "name": "Monthly review", "enabled": false, "timezone": ZONE,
        "trigger": {"type": "monthly", "days": days, "hour": 9, "minute": 15},
        "run_config": {"task_message": "Review the report"},
        "state": {"next_fire_at": "2028-03-31T12:15:00Z"},
    });
    let mut confirmed = original.clone();
    confirmed["trigger"] = serde_json::json!({
        "type": "monthly", "days": days, "hour": 18, "minute": 42, "second": 17,
    });
    confirmed["state"]["next_fire_at"] = serde_json::json!("2028-03-31T21:42:17Z");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        for fail in [true, false] {
            let (mut connection, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut connection).await;
            let (head, body) = request.split_once("\r\n\r\n").unwrap();
            assert_eq!(
                head.lines().next(),
                Some("PATCH /api/v1/schedules/monthly%2Freview/monthly-time HTTP/1.1")
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(body).unwrap(),
                serde_json::json!({"hour": 18, "minute": 42, "second": 17})
            );
            if fail {
                connection
                        .write_all(
                            b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                connection.shutdown().await.unwrap();
            } else {
                respond_test_http(&mut connection, "application/json", &confirmed.to_string())
                    .await;
            }
        }
    });
    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    app.schedules.schedules = vec![Schedule::from_view(
        serde_json::from_value(original).unwrap(),
    )];
    app.handle_key(key(KeyCode::Char('w'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert!(schedule_editor_preview(&app, "MONTHLY", "READY").contains("m edit monthly time"));
    app.handle_key(key(KeyCode::Char('m'))).await.unwrap();
    let expected_days = "Days of month  1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31";
    for width in [60, 120] {
        let opened = schedule_editor_preview_at_width(&app, "MONTHLY", "EDITING", width);
        assert!(opened.contains("Edit monthly time") && opened.contains("Time: 09:15"));
        assert!(opened.contains(&format!("Time zone  {ZONE}")));
        let lines: Vec<_> = opened.lines().collect();
        let start = lines
            .iter()
            .position(|line| line.contains("Days of month"))
            .unwrap();
        let end = lines
            .iter()
            .position(|line| line.contains("Time zone  "))
            .unwrap();
        let shown = lines[start..end]
            .iter()
            .map(|line| line.trim().trim_matches('│').trim())
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(shown, expected_days);
        assert!(opened.contains("Enter save") && opened.contains("Esc cancel"));
    }
    for _ in 0..5 {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for character in "24:00".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(!app.schedule_cadence_is_saving());
    assert_eq!(
        app.schedule_cadence.as_ref().unwrap().error.as_deref(),
        Some(SCHEDULE_CLOCK_INPUT_ERROR)
    );
    for _ in 0..5 {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for character in "18:42:17".chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    let budget = Duration::from_secs(5);
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let refused = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(refused).await.unwrap();
    let edit = app.schedule_cadence.as_ref().unwrap();
    assert_eq!(edit.draft, "18:42:17");
    assert_eq!(
        edit.error.as_deref(),
        Some("Editing Monthly time requires a newer Host")
    );
    assert_eq!(
        app.schedules.schedules[0].clock_time(ScheduleClockKind::Monthly),
        ScheduleClockTime::new(9, 15, 0)
    );
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let saved = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(saved).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert_eq!(app.status_message, "Monthly schedule time saved");
    let row = &app.schedules.schedules[0];
    let monthly = row.monthly_time.as_ref().unwrap();
    assert_eq!(monthly.days, days);
    assert_eq!(Some(monthly.time), ScheduleClockTime::new(18, 42, 17));
    assert_eq!(row.timezone.as_deref(), Some(ZONE));
    assert_eq!(row.next_run, Some("2028-03-31T21:42:17Z".parse().unwrap()));
    assert_eq!(row.name.as_deref(), Some("Monthly review"));
    assert_eq!(row.enabled, Some(false));
    assert_eq!(row.prompt.as_deref(), Some("Review the report"));
    for width in [60, 120] {
        let saved = schedule_editor_preview_at_width(&app, "MONTHLY", "SAVED", width);
        assert!(saved.contains("18:42:17"));
        assert!(!saved.contains("Edit monthly time"));
    }
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_once_time_edits_only_pending_tasks_and_keeps_the_refused_draft() {
    use chrono::Datelike;
    use tokio::io::AsyncWriteExt;

    const ID: &str = "once/review";
    let year = Utc::now().year() + 1;
    let old_at = format!("{year}-03-30T09:15:00Z");
    let entered = format!("{year}-04-30T18:42:17.250+08:00");
    let canonical = format!("{year}-04-30T10:42:17.250Z");
    let original = serde_json::json!({
        "id": ID, "name": "Once review", "enabled": false, "timezone": "Asia/Shanghai",
        "trigger": {"type": "once", "at": old_at},
        "run_config": {"task_message": "Review the report"},
        "state": {"next_fire_at": old_at},
    });
    let mut consumed = original.clone();
    consumed["id"] = serde_json::json!("consumed");
    consumed["name"] = serde_json::json!("Consumed review");
    consumed["state"] = serde_json::json!({"next_fire_at": null});
    let mut confirmed = original.clone();
    confirmed["trigger"]["at"] = serde_json::json!(canonical);
    confirmed["state"]["next_fire_at"] = serde_json::json!(canonical);
    let expected_body = serde_json::json!({"at": canonical});
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        for refuse in [true, false] {
            let (mut connection, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut connection).await;
            let (head, body) = request.split_once("\r\n\r\n").unwrap();
            assert_eq!(
                head.lines().next(),
                Some("PATCH /api/v1/schedules/once%2Freview/once-at HTTP/1.1")
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(body).unwrap(),
                expected_body
            );
            if refuse {
                connection
                        .write_all(
                            b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                connection.shutdown().await.unwrap();
            } else {
                respond_test_http(&mut connection, "application/json", &confirmed.to_string())
                    .await;
            }
        }
    });

    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    app.schedules.schedules = [consumed, original]
        .into_iter()
        .map(|view| Schedule::from_view(serde_json::from_value(view).unwrap()))
        .collect();

    assert!(!schedule_editor_preview(&app, "ONCE", "CONSUMED").contains("o edit once time"));
    app.handle_key(key(KeyCode::Char('o'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    assert!(schedule_editor_preview(&app, "ONCE", "READY").contains("o edit once time"));
    app.handle_key(key(KeyCode::Char('o'))).await.unwrap();
    assert_eq!(app.schedule_cadence.as_ref().unwrap().draft, old_at);
    for width in [60, 120] {
        let opened = schedule_editor_preview_at_width(&app, "ONCE", "EDITING", width);
        assert!(opened.contains("Edit once time") && opened.contains(&format!("At: {old_at}")));
        assert!(opened.contains("Include Z or an offset such as +08:00."));
        assert!(opened.contains("Enter save") && opened.contains("Esc cancel"));
    }

    for _ in 0..old_at.len() {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    let without_offset = format!("{year}-04-30T18:42:17");
    for character in without_offset.chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(!app.schedule_cadence_is_saving());
    assert_eq!(
        app.schedule_cadence.as_ref().unwrap().error.as_deref(),
        Some(SCHEDULE_ONCE_AT_INPUT_ERROR)
    );
    for _ in 0..without_offset.len() {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for character in entered.chars() {
        app.handle_key(key(KeyCode::Char(character))).await.unwrap();
    }

    let budget = Duration::from_secs(5);
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let refused = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(refused).await.unwrap();
    let editor = app.schedule_cadence.as_ref().unwrap();
    assert_eq!(editor.draft, entered);
    assert_eq!(
        editor.error.as_deref(),
        Some("Editing Once time requires a newer Host")
    );
    for width in [60, 120] {
        let refused = schedule_editor_preview_at_width(&app, "ONCE", "REFUSED", width);
        assert!(refused.contains(&entered));
        assert!(refused.contains("Editing Once time requires a newer Host"));
    }
    assert_eq!(
        app.schedules.schedules[1].next_run,
        Some(old_at.parse().unwrap())
    );

    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let saved = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(saved).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert_eq!(app.status_message, "Once schedule time saved");
    assert!(app.schedules.schedules[0].once_at.is_none());
    assert!(app.schedules.schedules[0].next_run.is_none());
    let row = &app.schedules.schedules[1];
    assert_eq!(row.once_at, Some(canonical.parse().unwrap()));
    assert_eq!(row.next_run, row.once_at);
    assert_eq!(row.name.as_deref(), Some("Once review"));
    assert_eq!(row.enabled, Some(false));
    assert_eq!(row.timezone.as_deref(), Some("Asia/Shanghai"));
    assert_eq!(row.prompt.as_deref(), Some("Review the report"));
    for width in [60, 120] {
        let saved = schedule_editor_preview_at_width(&app, "ONCE", "SAVED", width);
        assert!(saved.contains(&canonical));
        assert!(!saved.contains("Edit once time"));
    }
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_cron_expression_edits_only_ordinary_tasks_and_keeps_the_refused_draft() {
    use tokio::io::AsyncWriteExt;

    const ID: &str = "cron/review";
    const SAVED: &str = "0\t15\n4 * * MON-FRI";
    const ENTERED: &str = "7\t45\n9 * * MON-FRI";
    const PREVIOUS_NEXT: &str = "2035-07-02T20:15:00Z";
    const CONFIRMED_NEXT: &str = "2035-07-03T01:45:07Z";
    let original = serde_json::json!({
        "id": ID, "name": "Cron review", "enabled": false, "timezone": "Asia/Shanghai",
        "trigger": {"type": "cron", "expr": SAVED},
        "run_config": {"task_message": "Review the report"},
        "state": {"next_fire_at": PREVIOUS_NEXT},
    });
    let mut workflow = original.clone();
    workflow["id"] = serde_json::json!("workflow");
    workflow["name"] = serde_json::json!("Managed review");
    workflow["run_config"]["workflow_target"] = serde_json::json!({"workflow_id": "managed"});
    let mut confirmed = original.clone();
    confirmed["trigger"]["expr"] = serde_json::json!(ENTERED);
    confirmed["state"]["next_fire_at"] = serde_json::json!(CONFIRMED_NEXT);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        for refuse in [true, false] {
            let (mut connection, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut connection).await;
            let (head, body) = request.split_once("\r\n\r\n").unwrap();
            assert_eq!(
                head.lines().next(),
                Some("PATCH /api/v1/schedules/cron%2Freview/cron-expression HTTP/1.1")
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(body).unwrap(),
                serde_json::json!({"expr": ENTERED})
            );
            if refuse {
                connection
                        .write_all(
                            b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                connection.shutdown().await.unwrap();
            } else {
                respond_test_http(&mut connection, "application/json", &confirmed.to_string())
                    .await;
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    });

    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    app.schedules.schedules = [workflow, original]
        .into_iter()
        .map(|view| Schedule::from_view(serde_json::from_value(view).unwrap()))
        .collect();
    let shows_hint = |app: &App, phase: &str, hint: &str| {
        schedule_editor_preview(app, "CRON", phase)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .contains(hint)
    };
    assert!(!shows_hint(&app, "WORKFLOW", "x edit Cron expression"));
    app.handle_key(key(KeyCode::Char('x'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert!(!app.wants_bracketed_paste());
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    assert!(shows_hint(&app, "READY", "x edit Cron expression"));
    app.handle_key(key(KeyCode::Char('x'))).await.unwrap();
    assert_eq!(app.schedule_cadence.as_ref().unwrap().draft, SAVED);
    assert!(app.wants_bracketed_paste());
    for width in [60, 120] {
        let opened = schedule_editor_preview_at_width(&app, "CRON", "EDITING", width);
        for expected in [
            "Edit Cron expression",
            "Expression 0 15 4 * * MON-FRI",
            "Time zone  Asia/Shanghai",
            "sec min hour day month weekday [year]",
            "Enter save",
            "Esc cancel",
            "Ctrl+U clear",
        ] {
            assert!(opened.contains(expected), "{expected:?}\n{opened}");
        }
    }
    app.handle_key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(!app.schedule_cadence_is_saving());
    assert_eq!(
        app.schedule_cadence.as_ref().unwrap().error.as_deref(),
        Some(SCHEDULE_CRON_INPUT_ERROR)
    );
    app.handle_key(key(KeyCode::Char('7'))).await.unwrap();
    app.handle_event(AppEvent::Paste("\t45\n9 * * MON-FRI".into()))
        .await
        .unwrap();
    assert_eq!(app.schedule_cadence.as_ref().unwrap().draft, ENTERED);
    assert!(!app.schedule_cadence_is_saving());
    for refuse in [true, false] {
        app.handle_key(key(KeyCode::Enter)).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(event, AppEvent::ScheduleCadenceFinished { .. }));
        app.handle_event(event).await.unwrap();
        if refuse {
            let editor = app.schedule_cadence.as_ref().unwrap();
            assert_eq!(editor.draft, ENTERED);
            assert_eq!(
                editor.error.as_deref(),
                Some("Editing a Cron expression requires a newer Host")
            );
            assert_eq!(
                app.schedules.schedules[1].next_run,
                Some(PREVIOUS_NEXT.parse().unwrap())
            );
            let refused = schedule_editor_preview(&app, "CRON", "REFUSED");
            assert!(refused.contains("Editing a Cron expression requires a newer Host"));
            assert!(refused.contains("7 45 9 * * MON-FRI"));
        }
    }
    assert!(app.schedule_cadence.is_none());
    assert_eq!(app.status_message, "Cron schedule expression saved");
    assert!(!app.wants_bracketed_paste());
    assert!(app.schedules.schedules[0].cron_expression.is_none());
    let row = &app.schedules.schedules[1];
    assert_eq!(row.cron_expression.as_deref(), Some(ENTERED));
    assert_eq!(row.next_run, Some(CONFIRMED_NEXT.parse().unwrap()));
    assert_eq!(row.name.as_deref(), Some("Cron review"));
    assert_eq!(row.enabled, Some(false));
    assert_eq!(row.timezone.as_deref(), Some("Asia/Shanghai"));
    assert_eq!(row.prompt.as_deref(), Some("Review the report"));
    for width in [60, 120] {
        let saved = schedule_editor_preview_at_width(&app, "CRON", "SAVED", width);
        assert!(
            saved.lines().any(|line| {
                line.contains("› Cron review") && line.contains("7 45 9 * * MON-FRI")
            }),
            "{saved}"
        );
    }

    app.set_keymap(
            Keymap::from_json(
                r#"{"bindings":[{"context":"schedules","action":"edit-schedule-cron-expression","keys":["F8"]}]}"#,
            )
            .unwrap(),
            None,
        );
    assert!(shows_hint(&app, "REMAPPED", "F8 edit Cron expression"));
    app.handle_key(key(KeyCode::Char('x'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    app.handle_key(key(KeyCode::F(8))).await.unwrap();
    assert_eq!(app.schedule_cadence.as_ref().unwrap().draft, ENTERED);
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_interval_updates_one_row_through_the_host_and_fences_catalogs() {
    use tokio::sync::oneshot;

    const ID: &str = "release/review";
    const ORIGINAL: &str = r#"{"schedules":[
            {"id":"release/review","name":"Release review","enabled":true,
             "trigger":{"type":"interval","every_seconds":90},
             "state":{"next_fire_at":"2028-01-26T09:10:00Z"},
             "run_config":{"task_message":"Check the release"}},
            {"id":"other","name":"Future schedule","trigger":{"type":"future"}}
        ]}"#;
    let confirmed_catalog = ORIGINAL
        .replace("\"every_seconds\":90", "\"every_seconds\":120")
        .replace("09:10:00Z", "09:12:00Z");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let (old_seen, old_started) = oneshot::channel();
    let (edit_seen, edit_started) = oneshot::channel();
    let (allow_edit, wait_edit) = oneshot::channel();
    let (allow_fresh, wait_fresh) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut initial, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut initial).await, "/api/v1/schedules");
        respond_test_http(&mut initial, "application/json", ORIGINAL).await;

        let (mut stale, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut stale).await, "/api/v1/schedules");
        old_seen.send(()).unwrap();

        let (mut patch, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut patch).await;
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            head.lines().next(),
            Some("PATCH /api/v1/schedules/release%2Freview/interval HTTP/1.1")
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            serde_json::json!({"every_seconds": 120})
        );
        edit_seen.send(()).unwrap();
        wait_edit.await.unwrap();
        respond_test_http(
            &mut patch,
            "application/json",
            r#"{"id":"release/review","name":"Unrelated name","enabled":false,
                    "trigger":{"type":"interval","every_seconds":120},
                    "state":{"next_fire_at":"2028-01-26T09:12:00Z"},
                    "run_config":{"task_message":"Unrelated task"}}"#,
        )
        .await;

        let (mut fresh, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut fresh).await, "/api/v1/schedules");
        respond_test_http(&mut stale, "application/json", ORIGINAL).await;
        wait_fresh.await.unwrap();
        respond_test_http(&mut fresh, "application/json", &confirmed_catalog).await;
    });

    async fn event(rx: &mut mpsc::UnboundedReceiver<AppEvent>) -> AppEvent {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
    }
    let mut app = App::new(client.clone());
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx.clone());
    app.tab = Tab::Schedules;
    app.set_keymap(
            Keymap::from_json(
                r#"{"bindings":[{"context":"schedules","action":"edit-schedule-interval","keys":["/"]}]}"#,
            )
            .unwrap(),
            None,
        );
    app.load_schedule_catalog(client.clone(), tx.clone());
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert!(schedule_editor_preview(&app, "INTERVAL", "READY").contains("/ edit interval"));
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert!(!schedule_editor_preview(&app, "INTERVAL", "UNKNOWN").contains("edit interval"));
    app.handle_key(key(KeyCode::Up)).await.unwrap();
    app.handle_key(key(KeyCode::Char('i'))).await.unwrap();
    assert!(app.schedule_cadence.is_none());

    app.load_schedule_catalog(client, tx);
    let budget = Duration::from_secs(5);
    tokio::time::timeout(budget, old_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    let edit = schedule_editor_preview(&app, "INTERVAL", "EDITING");
    assert!(edit.contains("Edit interval") && edit.contains("Every (seconds): 90"));
    assert!(edit.contains("Enter save") && edit.contains("Esc cancel"));
    for code in [
        KeyCode::Backspace,
        KeyCode::Backspace,
        KeyCode::Char('1'),
        KeyCode::Char('2'),
        KeyCode::Char('0'),
        KeyCode::Enter,
    ] {
        app.handle_key(key(code)).await.unwrap();
    }
    tokio::time::timeout(budget, edit_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_event(AppEvent::ScheduleCadenceFinished {
        generation: app.cadence_update.generation,
        schedule_id: "other".into(),
        result: Err("Stale acknowledgement".into()),
    })
    .await
    .unwrap();
    assert!(app.schedule_cadence_is_saving());
    assert_eq!(app.schedules.schedules[0].interval_seconds, Some(90));
    assert!(schedule_editor_preview(&app, "INTERVAL", "PENDING").contains("Saving…"));

    allow_edit.send(()).unwrap();
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    let assert_saved = |app: &App| {
        let selected = &app.schedules.schedules[app.schedules.selected];
        assert_eq!(selected.id, ID);
        assert_eq!(selected.name.as_deref(), Some("Release review"));
        assert_eq!(selected.prompt.as_deref(), Some("Check the release"));
        assert_eq!(selected.enabled, Some(true));
        assert_eq!(selected.interval_seconds, Some(120));
        assert_eq!(
            selected.cadence_detail.as_deref(),
            Some("Every 120 seconds")
        );
        assert_eq!(
            selected.next_run,
            Some("2028-01-26T09:12:00Z".parse().unwrap())
        );
        assert_eq!(
            app.schedules.schedules[1].name.as_deref(),
            Some("Future schedule")
        );
    };
    assert_saved(&app);
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert_saved(&app);
    allow_fresh.send(()).unwrap();
    app.handle_event(event(&mut rx).await).await.unwrap();
    assert_saved(&app);
    assert!(schedule_editor_preview(&app, "INTERVAL", "SAVED").contains("Every 120 seconds"));
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_interval_keeps_draft_after_refusal_and_on_an_older_host() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        for (status, body) in [
            (
                "409 Conflict",
                r#"{"error":{"code":"schedule_no_future_occurrence","message":"internal details"}}"#,
            ),
            ("404 Not Found", ""),
        ] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut stream).await;
            let (headers, payload) = request.split_once("\r\n\r\n").unwrap();
            assert_eq!(
                headers.lines().next(),
                Some("PATCH /api/v1/schedules/selected/interval HTTP/1.1")
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(payload).unwrap(),
                serde_json::json!({"every_seconds": 60})
            );
            let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(120), listener.accept())
                .await
                .is_err(),
            "the older Host received a fallback request"
        );
    });
    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    let view = serde_json::from_str(
        r#"{"id":"selected","name":"Original","trigger":{"type":"interval","every_seconds":15}}"#,
    )
    .unwrap();
    app.schedules.schedules = vec![Schedule::from_view(view)];
    for code in [
        KeyCode::Char('i'),
        KeyCode::Backspace,
        KeyCode::Backspace,
        KeyCode::Char('0'),
        KeyCode::Enter,
    ] {
        app.handle_key(key(code)).await.unwrap();
    }
    let invalid = schedule_editor_preview(&app, "INTERVAL", "INVALID");
    assert!(invalid.contains("Enter a positive whole number of seconds"));
    assert!(!app.schedule_cadence_is_saving());
    app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    for _ in 0..21 {
        app.handle_key(key(KeyCode::Char('9'))).await.unwrap();
    }
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let draft = app.schedule_cadence.as_ref().unwrap();
    assert_eq!(draft.draft.len(), 20);
    assert_eq!(draft.error.as_deref(), Some("Interval is too large"));
    for _ in 0..20 {
        app.handle_key(key(KeyCode::Backspace)).await.unwrap();
    }
    for code in [KeyCode::Char('6'), KeyCode::Char('0')] {
        app.handle_key(key(code)).await.unwrap();
    }
    for (phase, error) in [
        ("REFUSED", "Schedule has no future occurrence"),
        ("UNSUPPORTED", "Editing the interval requires a newer Host"),
    ] {
        app.handle_key(key(KeyCode::Enter)).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        app.handle_event(event).await.unwrap();
        let edit = app.schedule_cadence.as_ref().unwrap();
        assert_eq!(edit.draft, "60");
        assert_eq!(edit.error.as_deref(), Some(error));
        assert!(!app.schedule_cadence_is_saving());
        assert_eq!(app.schedules.schedules[0].interval_seconds, Some(15));
        let visible = schedule_editor_preview(&app, "INTERVAL", phase);
        assert!(visible.contains("Every (seconds): 60") && visible.contains(error));
        assert!(!visible.contains("internal details"));
    }
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.schedule_cadence.is_none());
    assert_eq!(
        app.schedules.schedules[app.schedules.selected].id,
        "selected"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_interval_closes_on_chat_departure_and_reconciles_the_exact_pending_save() {
    let mut app = schedule_run_session_test_app(BambooClient::new("http://127.0.0.1:0"));
    let view = serde_json::from_str(
        r#"{"id":"schedule","name":"Interval","trigger":{"type":"interval","every_seconds":90}}"#,
    )
    .unwrap();
    app.schedules.schedules[0] = Schedule::from_view(view);
    app.handle_key(key(KeyCode::Char('i'))).await.unwrap();
    assert!(app.schedule_cadence.is_some());
    app.cadence_update = ScheduleUpdate {
        generation: 2,
        pending: Some(("schedule".into(), ScheduleCadenceValue::Interval(120))),
    };

    app.handle_event(AppEvent::SessionDeleted {
        session_id: "current-session".into(),
        result: Ok(()),
        session_picker_epoch: None,
    })
    .await
    .unwrap();
    assert_eq!(app.tab, Tab::Chat);
    assert!(app.schedule_cadence.is_none());
    assert!(app.schedule_cadence_is_saving());
    let chat_status = app.status_message.clone();
    let mut confirmed = app.schedules.schedules[0].clone();
    confirmed.interval_seconds = Some(120);
    confirmed.cadence_detail = Some("Every 120 seconds".into());
    for generation in [1, 2] {
        app.handle_event(AppEvent::ScheduleCadenceFinished {
            generation,
            schedule_id: "schedule".into(),
            result: Ok(confirmed.clone()),
        })
        .await
        .unwrap();
        assert_eq!(app.schedule_cadence_is_saving(), generation == 1);
    }
    assert_eq!(app.schedules.schedules[0].interval_seconds, Some(120));
    assert_eq!(app.status_message, chat_status);
    assert!(app.schedule_cadence.is_none());
}

#[tokio::test]
async fn schedule_toggle_key_updates_only_its_row_and_fences_an_older_catalog() {
    use ratatui::backend::TestBackend;
    use tokio::io::AsyncWriteExt;
    use tokio::sync::oneshot;

    const LIST_ERROR: &str = "Could not load schedules. Reopen Schedules to try again.";
    const ORIGINAL: &str = r#"{"schedules":[
            {"id":"first","name":"First review","enabled":true,"trigger":{"type":"interval","every_seconds":90}},
            {"id":"second","name":"Second review","enabled":true}
        ]}"#;
    const DISABLED: &str = r#"{"id":"first","name":"First review","enabled":false,
            "trigger":{"type":"interval","every_seconds":90},
            "state":{"next_fire_at":"2028-01-26T09:10:00Z"}}"#;
    const REORDERED: &str = r#"{"schedules":[
            {"id":"second","name":"Second review","enabled":true},
            {"id":"first","name":"First review","enabled":false,"trigger":{"type":"interval","every_seconds":90},
             "state":{"next_fire_at":"2028-01-26T09:10:00Z"}}
        ]}"#;

    async fn read_toggle(stream: &mut tokio::net::TcpStream, enabled: bool) {
        let request = read_test_http_request(stream).await;
        let (headers, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            headers.lines().next(),
            Some("PATCH /api/v1/schedules/first HTTP/1.1")
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            serde_json::json!({"enabled": enabled})
        );
    }

    async fn reply_error(stream: &mut tokio::net::TcpStream, status: &str, body: &str) {
        let reply = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        stream.write_all(reply.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
    }

    let preview = |app: &App, phase: &str| {
        let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
        terminal
            .draw(|frame| crate::ui::render(frame, app))
            .unwrap();
        let text = terminal
            .backend()
            .buffer()
            .content()
            .chunks(60)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n");
        if std::env::var_os("BAMBOO_TUI_CAPTURE_SCHEDULE_TOGGLE").is_some() {
            eprintln!(
                "SCHEDULE TOGGLE {phase} PREVIEW\n{text}\nEND SCHEDULE TOGGLE {phase} PREVIEW"
            );
        }
        text
    };
    let shows_catalog_error = |frame: &str| {
        frame
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .contains(LIST_ERROR)
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let (old_get_seen, old_get_started) = oneshot::channel();
    let (patch_seen, patch_started) = oneshot::channel();
    let (allow_patch, wait_patch) = oneshot::channel();
    let (allow_refresh, wait_refresh) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut cold, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut cold).await.lines().next(),
            Some("GET /api/v1/schedules HTTP/1.1")
        );
        reply_error(&mut cold, "503 Service Unavailable", "RAW_COLD_CATALOG").await;

        let (mut first, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut first).await, "/api/v1/schedules");
        respond_test_http(&mut first, "application/json", ORIGINAL).await;

        let (mut old, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut old).await, "/api/v1/schedules");
        old_get_seen.send(()).unwrap();
        let (mut patch, _) = listener.accept().await.unwrap();
        read_toggle(&mut patch, false).await;
        patch_seen.send(()).unwrap();
        wait_patch.await.unwrap();
        respond_test_http(&mut patch, "application/json", DISABLED).await;

        let (mut current, _) = listener.accept().await.unwrap();
        assert_eq!(read_test_http_path(&mut current).await, "/api/v1/schedules");
        respond_test_http(&mut old, "application/json", ORIGINAL).await;
        wait_refresh.await.unwrap();
        respond_test_http(&mut current, "application/json", REORDERED).await;

        let (mut refused, _) = listener.accept().await.unwrap();
        read_toggle(&mut refused, true).await;
        reply_error(
            &mut refused,
            "409 Conflict",
            r#"{"error":{"code":"schedule_no_future_occurrence","message":"RAW_SCHEDULE_ERROR"}}"#,
        )
        .await;

        let (mut failed_refresh, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut failed_refresh)
                .await
                .lines()
                .next(),
            Some("GET /api/v1/schedules HTTP/1.1")
        );
        reply_error(
            &mut failed_refresh,
            "503 Service Unavailable",
            r#"{"error":{"message":"RAW_REFRESH_DIAGNOSTIC"}}"#,
        )
        .await;

        let (mut runs, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut runs).await.lines().next(),
            Some("GET /api/v1/schedules/first/runs HTTP/1.1")
        );
        respond_test_http(
            &mut runs,
            "application/json",
            r#"{"schedule_id":"first","runs":[]}"#,
        )
        .await;

        let (mut recovered, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut recovered).await.lines().next(),
            Some("GET /api/v1/schedules HTTP/1.1")
        );
        let mut catalog: serde_json::Value = serde_json::from_str(REORDERED).unwrap();
        catalog["schedules"].as_array_mut().unwrap().reverse();
        respond_test_http(&mut recovered, "application/json", &catalog.to_string()).await;
    });

    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Mcp;
    app.set_keymap(
        Keymap::from_json(
            r#"{"bindings":[
            {"context":"schedules","action":"toggle-schedule-enabled","keys":["/"]}
        ]}"#,
        )
        .unwrap(),
        None,
    );
    let budget = Duration::from_secs(5);
    async fn next_event(rx: &mut mpsc::UnboundedReceiver<AppEvent>) -> AppEvent {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
    }

    app.handle_key(key(KeyCode::Char('4'))).await.unwrap();
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    assert_eq!(app.tab, Tab::Schedules);
    assert!(app.schedules.schedules.is_empty());
    assert_eq!(app.schedules.error.as_deref(), Some(LIST_ERROR));
    let cold = preview(&app, "COLD CATALOG FAILURE");
    assert!(shows_catalog_error(&cold), "{cold}");
    assert!(!cold.contains("RAW_COLD_CATALOG"), "{cold}");
    app.handle_key(key(KeyCode::Char('4'))).await.unwrap();
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    assert!(app.schedules.error.is_none());
    app.handle_key(key(KeyCode::Char('t'))).await.unwrap();
    assert!(!app.schedules.has_pending_toggle());
    app.handle_key(key(KeyCode::Char('4'))).await.unwrap();
    tokio::time::timeout(budget, old_get_started)
        .await
        .unwrap()
        .unwrap();

    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    tokio::time::timeout(budget, patch_started)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    assert!(app.schedules.toggle_pending_for("first"));
    assert_eq!(app.schedules.schedules[0].enabled, Some(true));
    let pending = preview(&app, "PENDING");
    assert!(pending.contains("Saving schedule…"), "{pending}");
    assert!(
        pending.contains("r run now") && pending.contains("Enter runs"),
        "{pending}"
    );

    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    assert!(!app.schedules.toggle_pending_for("second"));
    assert_eq!(app.schedules.selected, 1);
    let busy = preview(&app, "OTHER ROW");
    assert!(busy.contains("Saving another schedule…"), "{busy}");
    allow_patch.send(()).unwrap();
    let saved = next_event(&mut rx).await;
    assert!(
        matches!(&saved, AppEvent::ScheduleToggleFinished { schedule_id, .. } if schedule_id == "first")
    );
    app.handle_event(saved).await.unwrap();
    assert!(!app.schedules.has_pending_toggle());
    assert!(app.schedules.loading);
    assert_eq!(app.schedules.selected, 1);
    assert_eq!(app.schedules.schedules[0].enabled, Some(false));
    assert_eq!(
        app.schedules.schedules[0].next_run,
        Some("2028-01-26T09:10:00Z".parse().unwrap())
    );
    assert_eq!(app.schedules.schedules[1].enabled, Some(true));

    app.handle_event(next_event(&mut rx).await).await.unwrap();
    assert!(app.schedules.loading);
    assert_eq!(app.schedules.schedules[0].enabled, Some(false));
    allow_refresh.send(()).unwrap();
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    assert!(!app.schedules.loading);
    assert_eq!(app.schedules.selected, 0);
    assert_eq!(app.schedules.schedules[0].id, "second");
    assert_eq!(app.schedules.schedules[1].id, "first");

    app.handle_key(key(KeyCode::Down)).await.unwrap();
    let settled = preview(&app, "SETTLED");
    assert!(
        settled.contains("/ Enable") && settled.contains("Every 90 seconds"),
        "{settled}"
    );
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    assert!(!app.schedules.has_pending_toggle());
    assert!(!app.schedules.loading);
    assert_eq!(app.schedules.schedules[1].enabled, Some(false));
    assert_eq!(
        app.schedules.toggle_error_for("first"),
        Some("Schedule has no future occurrence")
    );
    assert_eq!(app.schedules.toggle_error_for("second"), None);
    let refusal = preview(&app, "REFUSAL");
    assert!(
        refusal.contains("Schedule has no future occurrence"),
        "{refusal}"
    );
    assert!(!refusal.contains("RAW_SCHEDULE_ERROR"), "{refusal}");

    app.handle_key(key(KeyCode::Char('4'))).await.unwrap();
    assert!(app.schedules.loading);
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    assert!(!app.schedules.loading);
    assert_eq!(app.schedules.error.as_deref(), Some(LIST_ERROR));
    let selected = &app.schedules.schedules[app.schedules.selected];
    assert_eq!(selected.id, "first");
    assert_eq!(selected.enabled, Some(false));
    let cached = preview(&app, "REFRESH FAILED");
    let row = cached
        .lines()
        .find(|row| row.contains("› First review"))
        .unwrap();
    assert!(row.contains("disabled"), "{cached}");
    assert!(shows_catalog_error(&cached), "{cached}");
    for expected in ["Every 90 seconds", "/ Enable", "Enter runs", "r run now"] {
        assert!(cached.contains(expected), "missing {expected:?}\n{cached}");
    }
    assert!(!cached.contains("RAW_REFRESH_DIAGNOSTIC"), "{cached}");

    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    let runs = app.schedule_runs.as_ref().unwrap();
    assert_eq!(runs.schedule_id, "first");
    assert!(matches!(&runs.content, ScheduleRunsContent::Loaded(rows) if rows.is_empty()));
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.schedule_runs.is_none());

    app.handle_key(key(KeyCode::Char('4'))).await.unwrap();
    app.handle_event(next_event(&mut rx).await).await.unwrap();
    assert!(app.schedules.error.is_none());
    assert_eq!(
        app.schedules.selected, 0,
        "selection follows the retained ID"
    );
    assert_eq!(app.schedules.schedules[0].id, "first");
    assert_eq!(app.schedules.schedules[0].enabled, Some(false));
    tokio::time::timeout(budget, server).await.unwrap().unwrap();
}

#[test]
fn schedule_update_accepts_one_matching_reply_after_wraparound() {
    let mut update = ScheduleUpdate::new();
    update.generation = u64::MAX - 1;
    let previous = update.start("first", "before");
    let current = update.start("first", "after");
    assert_eq!(current, 0);
    assert_eq!(update.finish(previous, "first"), None);
    assert_eq!(update.finish(current, "second"), None);
    assert!(update.pending_for("first"));
    assert_eq!(update.finish(current, "first"), Some("after"));
    assert_eq!(update.finish(current, "first"), None);
}

#[tokio::test]
async fn schedule_toggle_ignores_unmatched_events_and_does_not_reinsert_a_missing_row() {
    let mut app = schedule_run_session_test_app(BambooClient::new("http://127.0.0.1:0"));
    let id = app.schedules.schedules[0].id.clone();
    let previous = app.schedules.schedules[0].clone();
    let mut saved = previous.clone();
    saved.enabled = Some(false);
    app.schedules.toggle = ScheduleUpdate {
        generation: 2,
        pending: Some((id.clone(), false)),
    };
    for (generation, schedule_id) in [(1, id.clone()), (2, "second".into())] {
        app.handle_event(AppEvent::ScheduleToggleFinished {
            generation,
            schedule_id,
            result: Ok(saved.clone()),
        })
        .await
        .unwrap();
        assert!(app.schedules.toggle_pending_for(&id));
        assert_eq!(app.schedules.schedules[0].enabled, Some(true));
    }
    app.handle_event(AppEvent::ScheduleToggleFinished {
        generation: 2,
        schedule_id: id.clone(),
        result: Ok(previous),
    })
    .await
    .unwrap();
    assert!(!app.schedules.has_pending_toggle());
    assert_eq!(app.schedules.schedules[0].enabled, Some(true));
    assert_eq!(
        app.schedules.toggle_error_for(&id),
        Some("Invalid schedule toggle response")
    );

    app.schedules.toggle = ScheduleUpdate {
        generation: 3,
        pending: Some((id.clone(), false)),
    };
    app.schedules.install_catalog(Vec::new());
    app.handle_event(AppEvent::ScheduleToggleFinished {
        generation: 3,
        schedule_id: id.clone(),
        result: Ok(saved),
    })
    .await
    .unwrap();
    assert!(!app.schedules.has_pending_toggle());
    assert!(app.schedules.schedules.is_empty());
    assert_eq!(app.schedules.toggle_error_for(&id), None);
}

#[tokio::test]
async fn schedule_sessions_opens_a_retained_session_without_running_the_schedule_again() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let runs = r#"{"schedule_id":"schedule","runs":[
                {"run_id":"unlinked","scheduled_for":"2026-10-20T10:15:00Z","status":"skipped"}
            ]}"#;
        let sessions = r#"{"schedule_id":"schedule","sessions":[
                {"id":"newer-session","title":"Newer Session","created_by_schedule_id":"schedule"},
                {"id":"retained-session","title":"Older Session","created_by_schedule_id":"schedule","is_running":true}
            ]}"#;
        let summary = r#"{"session":{"id":"retained-session","title":"Older Session","is_running":true,"message_count":1}}"#;
        let history = r#"{"session_id":"retained-session","messages":[{"id":"a1","role":"assistant","content":"retained schedule history"}]}"#;
        for (path, body) in [
            ("/api/v1/schedules/schedule/runs", runs),
            ("/api/v1/schedules/schedule/sessions", sessions),
            ("/api/v1/sessions/retained-session", summary),
            ("/api/v1/history/retained-session", history),
            ("/api/v1/sessions/retained-session", summary),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            assert_eq!(
                request.lines().next(),
                Some(format!("GET {path} HTTP/1.1").as_str())
            );
            respond_test_http(&mut socket, "application/json", body).await;
        }

        // A resumed active Session subscribes to its own events. The
        // other requests are the standard read-only Chat refreshes.
        let mut expected = HashMap::from([
            (
                "/api/v1/events/retained-session",
                ("text/event-stream", "data: [DONE]\n\n"),
            ),
            (
                "/api/v1/sessions/retained-session",
                ("application/json", summary),
            ),
            (
                "/api/v1/sessions/retained-session/task",
                ("application/json", r#"{"tasks":[]}"#),
            ),
            (
                "/api/v1/sessions/retained-session/loop",
                ("application/json", "null"),
            ),
            (
                "/api/v1/subagents/snapshot",
                ("application/json", r#"{"sessions":[]}"#),
            ),
        ]);
        while !expected.is_empty() {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            let mut request_line = request.lines().next().unwrap().split_whitespace();
            assert_eq!(request_line.next(), Some("GET"), "{request}");
            let path = request_line.next().unwrap();
            let (content_type, body) = expected
                .remove(path)
                .unwrap_or_else(|| panic!("unexpected read {path}"));
            respond_test_http(&mut socket, content_type, body).await;
        }
    });

    let mut app = schedule_run_session_test_app(client);
    let mut cached = SessionUiContext::blank(app.allocate_context_id());
    cached.chat.session_id = Some("retained-session".into());
    cached.chat.history_loaded = true;
    cached.chat.messages = vec![asst_msg("stale cache")];
    app.cache_context(cached);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let budget = Duration::from_secs(5);
    let result = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(result).await.unwrap();
    assert_eq!(
        app.schedule_runs.as_ref().unwrap().selected_session_id(),
        None
    );
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_key(key(KeyCode::Char('x'))).await.unwrap();
    assert!(app.opening_session_id.is_none());
    app.handle_key(key(KeyCode::Esc)).await.unwrap();

    app.handle_key(key(KeyCode::Char('s'))).await.unwrap();
    assert!(matches!(
        app.schedule_sessions.as_ref().unwrap().content,
        ScheduleSessionsContent::Loading
    ));
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.opening_session_id.is_none());
    let result = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(result).await.unwrap();
    assert_eq!(
        app.schedule_sessions
            .as_ref()
            .unwrap()
            .selected_session()
            .unwrap()
            .id,
        "newer-session"
    );
    app.handle_key(key(KeyCode::PageDown)).await.unwrap();
    assert_eq!(
        app.schedule_sessions
            .as_ref()
            .unwrap()
            .selected_session()
            .unwrap()
            .id,
        "retained-session"
    );
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.schedule_session_is_opening());
    let opening_epoch = app.opening_session_epoch;
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert_eq!(app.opening_session_epoch, opening_epoch);
    assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));

    let result = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(result).await.unwrap();
    assert!(app.schedule_sessions.is_none());
    assert!(app.schedule_runs.is_none());
    assert!(!app.schedule_session_is_opening());
    assert_eq!(app.tab, Tab::Chat);
    assert_eq!(app.chat.session_id.as_deref(), Some("retained-session"));
    assert_eq!(app.chat.messages[0].content, "retained schedule history");
    assert!(app.chat.streaming);
    tokio::time::timeout(budget, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn schedule_sessions_ignores_queued_replies_after_close_and_reselection() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let initial = r#"{"schedule_id":"schedule","sessions":[{"id":"obsolete","created_by_schedule_id":"schedule"}]}"#;
        let replacement = r#"{"schedule_id":"second","sessions":[
                {"id":"first-session","created_by_schedule_id":"second"},
                {"id":"gone-session","created_by_schedule_id":"second"}
            ]}"#;
        let summary = r#"{"session":{"id":"first-session","message_count":1}}"#;
        let history = r#"{"session_id":"first-session","messages":[{"id":"a1","role":"assistant","content":"stale history"}]}"#;
        for (path, body) in [
            ("/api/v1/schedules/schedule/sessions", initial),
            ("/api/v1/schedules/second/sessions", replacement),
            ("/api/v1/sessions/first-session", summary),
            ("/api/v1/history/first-session", history),
            ("/api/v1/sessions/first-session", summary),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(read_test_http_path(&mut socket).await, path);
            respond_test_http(&mut socket, "application/json", body).await;
        }
        let (mut gone, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut gone).await,
            "/api/v1/sessions/gone-session"
        );
        let body = "RAW_SESSION_ERROR";
        let response = format!(
            "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        gone.write_all(response.as_bytes()).await.unwrap();
        gone.shutdown().await.unwrap();
    });

    let mut app = schedule_run_session_test_app(client);
    let mut second = app.schedules.schedules[0].clone();
    second.id = "second".into();
    second.name = Some("Second schedule".into());
    app.schedules.schedules.push(second);
    app.set_keymap(
        Keymap::from_json(
            r#"{"bindings":[
            {"context":"schedules","action":"open-schedule-sessions","keys":["F8"]}
        ]}"#,
        )
        .unwrap(),
        None,
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    let budget = Duration::from_secs(5);
    app.handle_key(key(KeyCode::Char('s'))).await.unwrap();
    assert!(app.schedule_sessions.is_none());
    app.handle_key(key(KeyCode::F(8))).await.unwrap();
    let late = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.schedule_sessions.is_none());
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::F(8))).await.unwrap();
    app.handle_event(late).await.unwrap();
    let pane = app.schedule_sessions.as_ref().unwrap();
    assert_eq!(pane.name, "Second schedule");
    assert!(matches!(pane.content, ScheduleSessionsContent::Loading));

    let result = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(result).await.unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.schedule_session_is_opening());
    let late = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_event(late).await.unwrap();
    assert!(!app.schedule_session_is_opening());
    assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));
    assert!(app.chat.messages.is_empty());

    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let refused = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(refused).await.unwrap();
    let pane = app.schedule_sessions.as_ref().unwrap();
    assert_eq!(pane.selected_session().unwrap().id, "gone-session");
    assert_eq!(pane.session_open_error, Some("Could not open this session"));
    assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));
    assert_eq!(app.tab, Tab::Schedules);
    tokio::time::timeout(budget, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn schedule_sessions_rejects_history_without_a_session_id() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let (mut list, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut list).await,
            "/api/v1/schedules/schedule/sessions"
        );
        respond_test_http(
                &mut list,
                "application/json",
                r#"{"schedule_id":"schedule","sessions":[{"id":"row","created_by_schedule_id":"schedule"}]}"#,
            ).await;
        let summary = r#"{"session":{"id":"row","message_count":0}}"#;
        for history in [r#"{"messages":[]}"#, r#"{"session_id":"","messages":[]}"#] {
            for (path, body) in [
                ("/api/v1/sessions/row", summary),
                ("/api/v1/history/row", history),
                ("/api/v1/sessions/row", summary),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert_eq!(read_test_http_path(&mut socket).await, path);
                respond_test_http(&mut socket, "application/json", body).await;
            }
        }
    });

    let mut app = schedule_run_session_test_app(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    let budget = Duration::from_secs(5);
    app.handle_key(key(KeyCode::Char('s'))).await.unwrap();
    let list = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(list).await.unwrap();
    for _ in 0..2 {
        app.handle_key(key(KeyCode::Enter)).await.unwrap();
        let refusal = tokio::time::timeout(budget, rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(&refusal, AppEvent::SessionOpened { result: Err(error), .. }
                if error == "session response did not match the selected session")
        );
        app.handle_event(refusal).await.unwrap();
        let pane = app.schedule_sessions.as_ref().unwrap();
        assert_eq!(pane.selected_session().unwrap().id, "row");
        assert_eq!(pane.session_open_error, Some("Could not open this session"));
        assert_eq!(app.tab, Tab::Schedules);
        assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));
        assert!(!app.schedule_session_is_opening());
    }
    tokio::time::timeout(budget, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn deleting_active_chat_closes_schedule_sessions_and_discards_queued_open() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let list = r#"{"schedule_id":"schedule","sessions":[{"id":"row","created_by_schedule_id":"schedule"}]}"#;
        let summary = r#"{"session":{"id":"row","message_count":1}}"#;
        let history = r#"{"session_id":"row","messages":[{"id":"a1","role":"assistant","content":"must stay out of the new chat"}]}"#;
        for (path, body) in [
            ("/api/v1/schedules/schedule/sessions", list),
            ("/api/v1/sessions/row", summary),
            ("/api/v1/history/row", history),
            ("/api/v1/sessions/row", summary),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(read_test_http_path(&mut socket).await, path);
            respond_test_http(&mut socket, "application/json", body).await;
        }
    });

    let mut app = schedule_run_session_test_app(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    let budget = Duration::from_secs(5);
    app.handle_key(key(KeyCode::Char('s'))).await.unwrap();
    let list = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(list).await.unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.schedule_session_is_opening());
    let late = tokio::time::timeout(budget, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(&late, AppEvent::SessionOpened { session_id, result: Ok(_), .. } if session_id == "row")
    );

    // An earlier Session delete completes while the scoped open is queued.
    app.handle_event(AppEvent::SessionDeleted {
        session_id: "current-session".into(),
        result: Ok(()),
        session_picker_epoch: None,
    })
    .await
    .unwrap();
    assert!(app.schedule_sessions.is_none());
    assert!(app.opening_session_task.is_none());
    assert!(app.opening_session_id.is_none());
    app.handle_event(late).await.unwrap();
    assert_eq!(app.tab, Tab::Chat);
    assert!(app.chat.session_id.is_none());
    assert!(app.chat.messages.is_empty());
    tokio::time::timeout(budget, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn schedule_runs_opens_selected_history_and_ignores_late_previous_reply() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let (old_request_seen, first_arrived) = tokio::sync::oneshot::channel();
    let (release_old_reply, wait_to_reply) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut first).await.lines().next(),
            Some("GET /api/v1/schedules/first/runs HTTP/1.1")
        );
        old_request_seen.send(()).unwrap();
        let (mut second, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut second).await.lines().next(),
            Some("GET /api/v1/schedules/second/runs HTTP/1.1")
        );
        respond_test_http(
            &mut second,
            "application/json",
            r#"{"schedule_id":"second","runs":[
                    {"run_id":"newer","scheduled_for":"2026-10-20T10:15:00Z","status":"success"},
                    {"run_id":"older","scheduled_for":"2026-10-20T08:15:00Z","status":"running"}
                ]}"#,
        )
        .await;
        wait_to_reply.await.unwrap();
        respond_test_http(
            &mut first,
            "application/json",
            r#"{"schedule_id":"first","runs":[]}"#,
        )
        .await;
    });

    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.tab = Tab::Schedules;
    app.schedules.schedules = ["first", "second"]
        .into_iter()
        .map(|id| Schedule {
            id: id.to_owned(),
            name: Some(format!("{id} schedule")),
            cron: None,
            cron_expression: None,
            cadence_detail: None,
            interval_seconds: None,
            daily_time: None,
            weekly_time: None,
            monthly_time: None,
            once_at: None,
            timezone: None,
            enabled: Some(true),
            prompt: None,
            last_run: None,
            next_run: None,
        })
        .collect();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(matches!(
        app.schedule_runs.as_ref().unwrap().content,
        ScheduleRunsContent::Loading
    ));
    tokio::time::timeout(Duration::from_secs(5), first_arrived)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.schedule_runs.is_none());
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();

    let current = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(current).await.unwrap();
    app.handle_key(key(KeyCode::PageDown)).await.unwrap();
    release_old_reply.send(()).unwrap();
    let late = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(late).await.unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert_eq!(pane.name, "second schedule");
    assert_eq!(pane.selected, 1);
    let ScheduleRunsContent::Loaded(runs) = &pane.content else {
        panic!("the selected schedule's runs should remain loaded");
    };
    assert_eq!(
        runs.iter()
            .map(|run| run.run_id.as_str())
            .collect::<Vec<_>>(),
        ["newer", "older"]
    );
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.schedule_runs.is_none());
    assert_eq!(app.schedules.selected, 1);
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_runs_ignores_a_prior_request_for_the_same_schedule() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.schedule_runs = Some(ScheduleRunsPane::new(
        "schedule".into(),
        "Schedule".into(),
        2,
    ));
    app.handle_event(AppEvent::ScheduleRunsLoaded {
        request_id: 1,
        schedule_id: "schedule".into(),
        result: Ok(Vec::new()),
    })
    .await
    .unwrap();
    assert!(matches!(
        app.schedule_runs.as_ref().unwrap().content,
        ScheduleRunsContent::Loading
    ));
    app.handle_event(AppEvent::ScheduleRunsLoaded {
        request_id: 2,
        schedule_id: "schedule".into(),
        result: Err("Could not fetch schedule runs".into()),
    })
    .await
    .unwrap();
    assert!(matches!(
        app.schedule_runs.as_ref().unwrap().content,
        ScheduleRunsContent::Failed(_)
    ));
}

fn schedule_run_session_test_app(client: BambooClient) -> App {
    let mut app = App::new(client);
    app.tab = Tab::Schedules;
    app.chat.session_id = Some("current-session".to_owned());
    app.schedules.schedules.push(Schedule {
        id: "schedule".to_owned(),
        name: Some("Schedule".to_owned()),
        cron: None,
        cron_expression: None,
        cadence_detail: None,
        interval_seconds: None,
        daily_time: None,
        weekly_time: None,
        monthly_time: None,
        once_at: None,
        timezone: None,
        enabled: Some(true),
        prompt: None,
        last_run: None,
        next_run: None,
    });
    app
}

fn linked_test_schedule_runs() -> ScheduleRunsPane {
    let mut pane = ScheduleRunsPane::new("schedule".into(), "Schedule".into(), 1);
    pane.content = ScheduleRunsContent::Loaded(
        [("run-1", "linked-session"), ("run-2", "other-session")]
            .into_iter()
            .map(|(run, session)| ScheduleRunView {
                run_id: run.to_owned(),
                scheduled_for: Utc::now(),
                status: "success".to_owned(),
                session_id: Some(session.to_owned()),
                workflow_run_id: None,
            })
            .collect(),
    );
    pane
}

#[tokio::test]
async fn schedule_run_cancel_key_requests_exact_run_and_refreshes_in_place() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let (post_seen, posted) = tokio::sync::oneshot::channel();
    let (release_post, hold_post) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut initial, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut initial).await.lines().next(),
            Some("GET /api/v1/schedules/schedule/runs HTTP/1.1")
        );
        respond_test_http(
                &mut initial,
                "application/json",
                r#"{"schedule_id":"schedule","runs":[
                    {"run_id":"ordinary","scheduled_for":"2026-10-20T08:15:00Z","status":"running","session_id":"linked-session"},
                    {"run_id":"workflow","scheduled_for":"2026-10-20T10:15:00Z","status":"running","session_id":"workflow-session","workflow_run_id":"wf-1"}
                ]}"#,
            )
            .await;

        let (mut post, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut post).await;
        assert_eq!(
            request.lines().next(),
            Some("POST /api/v1/schedules/schedule/runs/ordinary/cancel HTTP/1.1")
        );
        assert_eq!(request.split_once("\r\n\r\n").unwrap().1, "");
        post_seen.send(()).unwrap();
        hold_post.await.unwrap();
        let body = r#"{"schedule_id":"schedule","run_id":"ordinary","status":"cancel_requested"}"#;
        let response = format!(
                "HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        post.write_all(response.as_bytes()).await.unwrap();
        post.shutdown().await.unwrap();

        let (mut refreshed, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut refreshed).await.lines().next(),
            Some("GET /api/v1/schedules/schedule/runs HTTP/1.1")
        );
        respond_test_http(
                &mut refreshed,
                "application/json",
                r#"{"schedule_id":"schedule","runs":[
                    {"run_id":"workflow","scheduled_for":"2026-10-20T10:15:00Z","status":"running","session_id":"workflow-session","workflow_run_id":"wf-1"},
                    {"run_id":"ordinary","scheduled_for":"2026-10-20T08:15:00Z","status":"cancelled","session_id":"linked-session"}
                ]}"#,
            )
            .await;
    });

    let mut app = schedule_run_session_test_app(client);
    let keymap = Keymap::from_json(
        r#"{"bindings":[
                {"context":"schedule-runs","action":"cancel-scheduled-run","keys":["/"]}
            ]}"#,
    )
    .unwrap();
    app.set_keymap(keymap, None);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let initial = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(initial).await.unwrap();
    app.handle_key(key(KeyCode::Char('x'))).await.unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert!(pane.selected_run_can_request_cancel());
    assert!(pane.selected_cancel_state().is_none());

    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), posted)
        .await
        .unwrap()
        .unwrap();
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert_eq!(
        pane.selected_cancel_state(),
        Some(&ScheduleRunCancelState::Sending)
    );
    assert_eq!(pane.selected_run().unwrap().status, "running");
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert_eq!(pane.selected_run().unwrap().run_id, "workflow");
    assert!(pane.selected_cancel_state().is_none());
    assert!(!pane.selected_run_can_request_cancel());
    release_post.send(()).unwrap();

    let ack = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(ack).await.unwrap();
    assert!(app
        .schedule_runs
        .as_ref()
        .unwrap()
        .selected_cancel_state()
        .is_none());
    app.handle_key(key(KeyCode::Up)).await.unwrap();
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert_eq!(
        pane.selected_cancel_state(),
        Some(&ScheduleRunCancelState::Requested)
    );
    assert_eq!(pane.selected_run().unwrap().status, "running");
    assert_eq!(pane.selected_session_id(), Some("linked-session"));
    let request_id = pane.request_id;

    app.handle_key(key(KeyCode::Char('r'))).await.unwrap();
    assert!(app.schedule_runs.as_ref().unwrap().refreshing);
    let refreshed = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(refreshed).await.unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert_eq!(pane.request_id, request_id);
    assert_eq!(pane.selected, 1);
    assert_eq!(pane.selected_run().unwrap().run_id, "ordinary");
    assert_eq!(pane.selected_run().unwrap().status, "cancelled");
    assert!(pane.selected_cancel_state().is_none());
    assert!(!pane.refreshing);
    assert_eq!(app.tab, Tab::Schedules);
    assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));
    server.await.unwrap();
}

#[tokio::test]
async fn terminal_schedule_cancel_receipt_survives_an_older_run_history_refresh() {
    let mut app = schedule_run_session_test_app(BambooClient::new("http://127.0.0.1:0"));
    let mut pane = linked_test_schedule_runs();
    let mut running = pane.selected_run().unwrap().clone();
    running.status = "running".into();
    pane.content = ScheduleRunsContent::Loaded(vec![running.clone()]);
    pane.refreshing = true;
    pane.cancellations
        .insert("run-1".into(), ScheduleRunCancelState::Sending);
    app.schedule_runs = Some(pane);
    let mut terminal = running.clone();
    terminal.status = "cancelled".into();
    app.handle_event(AppEvent::ScheduleRunCancellationFinished {
        request_id: 1,
        schedule_id: "schedule".into(),
        run_id: "run-1".into(),
        result: Ok(CancelScheduleRunOutcome::Terminal(terminal)),
    })
    .await
    .unwrap();
    app.handle_event(AppEvent::ScheduleRunsLoaded {
        request_id: 1,
        schedule_id: "schedule".into(),
        result: Ok(vec![running]),
    })
    .await
    .unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert_eq!(pane.selected_run().unwrap().status, "cancelled");
    assert!(pane.selected_cancel_state().is_none());
    assert!(!pane.selected_run_can_request_cancel());

    let mut current = pane.selected_run().unwrap().clone();
    current.session_id = Some("recorded-session".into());
    app.schedule_runs.as_mut().unwrap().refreshing = true;
    app.handle_event(AppEvent::ScheduleRunsLoaded {
        request_id: 1,
        schedule_id: "schedule".into(),
        result: Ok(vec![current]),
    })
    .await
    .unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert_eq!(pane.selected_run().unwrap().status, "cancelled");
    assert_eq!(pane.selected_session_id(), Some("recorded-session"));
}

#[tokio::test]
async fn schedule_cancel_replies_are_scoped_to_the_exact_open_pane_and_run() {
    let mut app = schedule_run_session_test_app(BambooClient::new("http://127.0.0.1:0"));
    let mut pane = linked_test_schedule_runs();
    if let ScheduleRunsContent::Loaded(runs) = &mut pane.content {
        runs[0].status = "running".into();
    }
    pane.cancellations
        .insert("run-1".into(), ScheduleRunCancelState::Sending);
    app.schedule_runs = Some(pane);
    let result =
        |request_id, schedule_id: &str, run_id: &str| AppEvent::ScheduleRunCancellationFinished {
            request_id,
            schedule_id: schedule_id.to_owned(),
            run_id: run_id.to_owned(),
            result: Err("Schedule run not found".into()),
        };
    for wrong in [
        result(2, "schedule", "run-1"),
        result(1, "different-schedule", "run-1"),
        result(1, "schedule", "run-2"),
    ] {
        app.handle_event(wrong).await.unwrap();
        assert_eq!(
            app.schedule_runs.as_ref().unwrap().selected_cancel_state(),
            Some(&ScheduleRunCancelState::Sending)
        );
    }
    app.handle_event(result(1, "schedule", "run-1"))
        .await
        .unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert_eq!(
        pane.selected_cancel_state(),
        Some(&ScheduleRunCancelState::Failed(
            "Schedule run not found".into()
        ))
    );
    assert_eq!(pane.selected_run().unwrap().status, "running");
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    app.handle_event(result(1, "schedule", "run-1"))
        .await
        .unwrap();
    assert!(app.schedule_runs.is_none());

    let mut pane = linked_test_schedule_runs();
    pane.request_id = 2;
    pane.cancellations
        .insert("run-1".into(), ScheduleRunCancelState::Sending);
    app.schedule_runs = Some(pane);
    app.handle_event(result(1, "schedule", "run-1"))
        .await
        .unwrap();
    assert_eq!(
        app.schedule_runs.as_ref().unwrap().selected_cancel_state(),
        Some(&ScheduleRunCancelState::Sending)
    );

    app.schedule_runs.as_mut().unwrap().refreshing = true;
    app.handle_event(AppEvent::ScheduleRunsLoaded {
        request_id: 2,
        schedule_id: "schedule".into(),
        result: Ok(vec![]),
    })
    .await
    .unwrap();
    app.handle_event(result(2, "schedule", "run-1"))
        .await
        .unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert!(pane.selected_run().is_none());
    assert!(pane.cancellations.is_empty());
}

#[tokio::test]
async fn selected_schedule_run_opens_authoritative_session_after_an_observation_retry() {
    use ratatui::{backend::TestBackend, Terminal};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let summary =
            r#"{"session":{"id":"linked-session","model":"schedule-model","message_count":1}}"#;
        let runs = r#"{"schedule_id":"schedule","runs":[
                {"run_id":"run-unlinked","scheduled_for":"2026-10-20T10:15:00Z","status":"skipped"},
                {"run_id":"run-linked","scheduled_for":"2026-10-20T08:15:00Z","status":"success","session_id":"linked-session"}
            ]}"#;
        let first_history = r#"{"session_id":"linked-session","messages":[{"id":"a1","role":"assistant","content":"first snapshot"}]}"#;
        let final_history =
            r#"{"messages":[{"id":"a1","role":"assistant","content":"authoritative history"}]}"#;
        for (path, body) in [
            ("/api/v1/schedules/schedule/runs", runs),
            ("/api/v1/sessions/linked-session", summary),
            ("/api/v1/history/linked-session", first_history),
            ("/api/v1/sessions/linked-session", summary),
            ("/api/v1/sessions/linked-session", summary),
            ("/api/v1/history/linked-session", final_history),
            ("/api/v1/sessions/linked-session", summary),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(
                read_test_http_request(&mut socket).await.lines().next(),
                Some(format!("GET {path} HTTP/1.1").as_str())
            );
            respond_test_http(&mut socket, "application/json", body).await;
        }
    });
    let mut app = schedule_run_session_test_app(client);
    let mut cached = SessionUiContext::blank(app.allocate_context_id());
    cached.chat.session_id = Some("linked-session".to_owned());
    cached.chat.history_loaded = true;
    cached.chat.messages = vec![asst_msg("cached history")];
    app.cache_context(cached);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let runs = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(runs).await.unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(
        app.opening_session_id.is_none(),
        "the first run has no session"
    );

    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let first_epoch = app.opening_session_epoch;
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert_eq!(app.opening_session_epoch, first_epoch);
    assert!(app.schedule_run_session_is_opening());
    assert_eq!(app.tab, Tab::Schedules);
    assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));

    let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let frame: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(frame.contains("Opening Session…"), "{frame}");
    assert!(frame.contains("Esc close"), "{frame}");

    let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let newer_summary = app.next_summary_observation_epoch();
    app.session_views
        .get_mut("linked-session")
        .unwrap()
        .chat
        .latest_summary_observation_epoch = newer_summary;
    app.handle_event(first).await.unwrap();
    assert!(app.schedule_run_session_is_opening());
    assert!(app.opening_session_epoch > newer_summary);
    assert_eq!(app.schedule_runs.as_ref().unwrap().selected, 1);
    assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));

    let retry = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(retry).await.unwrap();
    assert!(app.schedule_runs.is_none());
    assert!(!app.schedule_run_session_is_opening());
    assert_eq!(app.tab, Tab::Chat);
    assert_eq!(app.chat.session_id.as_deref(), Some("linked-session"));
    assert_eq!(app.chat.messages[0].content, "authoritative history");
    assert_eq!(app.chat.model, "schedule-model");
    server.await.unwrap();
}

#[tokio::test]
async fn missing_schedule_run_session_keeps_the_pane_and_current_chat() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_request(&mut socket).await.lines().next(),
            Some("GET /api/v1/sessions/linked-session HTTP/1.1")
        );
        socket
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        socket.shutdown().await.unwrap();
    });
    let mut app = schedule_run_session_test_app(client);
    app.schedule_runs = Some(linked_test_schedule_runs());
    app.set_keymap(
        Keymap::from_json(
            r#"{"bindings":[{"context":"schedule-runs","action":"activate","keys":["/"]}]}"#,
        )
        .unwrap(),
        None,
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.handle_key(key(KeyCode::Char('/'))).await.unwrap();
    let missing = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        &missing,
        AppEvent::SessionOpened { result: Err(error), .. } if error.contains("404")
    ));
    app.handle_event(missing).await.unwrap();
    let pane = app.schedule_runs.as_ref().unwrap();
    assert!(!app.schedule_run_session_is_opening());
    assert_eq!(pane.selected, 0);
    assert_eq!(pane.selected_session_id(), Some("linked-session"));
    assert_eq!(pane.session_open_error, Some("Could not open this session"));
    assert_eq!(app.tab, Tab::Schedules);
    assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));
    server.await.unwrap();
}

#[tokio::test]
async fn schedule_run_open_rejects_mismatched_summary_or_history_ids() {
    for mismatched_read in 0..3 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            for (index, path) in [
                "/api/v1/sessions/linked-session",
                "/api/v1/history/linked-session",
                "/api/v1/sessions/linked-session",
            ]
            .into_iter()
            .enumerate()
            {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert_eq!(read_test_http_path(&mut socket).await, path);
                let id = if index == mismatched_read {
                    "other-session"
                } else {
                    "linked-session"
                };
                let body = if index == 1 {
                    serde_json::json!({"session_id": id, "messages": []})
                } else {
                    serde_json::json!({"session": {"id": id}})
                };
                respond_test_http(&mut socket, "application/json", &body.to_string()).await;
            }
        });
        let mut app = schedule_run_session_test_app(client);
        app.schedule_runs = Some(linked_test_schedule_runs());
        let (tx, mut rx) = mpsc::unbounded_channel();
        app.event_tx = Some(tx);
        app.handle_key(key(KeyCode::Enter)).await.unwrap();
        let mismatch = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            &mismatch,
            AppEvent::SessionOpened { result: Err(error), .. }
                if error == "session response did not match the selected run"
        ));
        app.handle_event(mismatch).await.unwrap();
        let pane = app.schedule_runs.as_ref().unwrap();
        assert_eq!(pane.selected_session_id(), Some("linked-session"));
        assert!(pane.session_open_error.is_some());
        assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));
        server.await.unwrap();
    }
}

#[tokio::test]
async fn changing_schedule_run_origin_ignores_a_queued_session_response() {
    for action in [Some(KeyCode::Esc), Some(KeyCode::Down), None] {
        let mut app = schedule_run_session_test_app(BambooClient::new("http://127.0.0.1:0"));
        app.schedule_runs = Some(linked_test_schedule_runs());
        app.schedule_runs_request_id = 1;
        let (tx, _rx) = mpsc::unbounded_channel();
        app.event_tx = Some(tx);
        app.handle_key(key(KeyCode::Enter)).await.unwrap();
        assert!(app.schedule_run_session_is_opening());
        let late = AppEvent::SessionOpened {
            session_id: "linked-session".to_owned(),
            epoch: app.opening_session_epoch,
            result: Ok(opened(vec![asst_msg("late history")])),
        };
        match action {
            Some(code) => app.handle_key(key(code)).await.unwrap(),
            None => app.open_schedule_runs(),
        }
        app.handle_event(late).await.unwrap();
        assert!(!app.schedule_run_session_is_opening());
        assert!(app.opening_session_task.is_none());
        assert_eq!(app.tab, Tab::Schedules);
        assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));
        assert!(app.chat.messages.is_empty());
        match action {
            Some(KeyCode::Esc) => assert!(app.schedule_runs.is_none()),
            Some(KeyCode::Down) => assert_eq!(app.schedule_runs.as_ref().unwrap().selected, 1),
            None => assert_eq!(app.schedule_runs.as_ref().unwrap().request_id, 2),
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn schedule_delete_requires_confirmation_owns_mouse_and_guards_in_flight() {
    use crossterm::event::{MouseEvent, MouseEventKind};

    let schedule = |index: usize| Schedule {
        id: format!("schedule-{index}"),
        name: Some(format!("计划 {index} 🧭")),
        cron: Some("0 * * * *".to_string()),
        cron_expression: None,
        cadence_detail: None,
        interval_seconds: None,
        daily_time: None,
        weekly_time: None,
        monthly_time: None,
        once_at: None,
        timezone: None,
        enabled: Some(true),
        prompt: None,
        last_run: None,
        next_run: None,
    };
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Schedules;
    app.schedules.schedules = (0..6).map(schedule).collect();
    app.schedules.selected = 2;

    app.handle_key(key(KeyCode::Char('d'))).await.unwrap();
    assert_eq!(
        app.pending_schedule_delete
            .as_ref()
            .map(|target| target.0.as_str()),
        Some("schedule-2")
    );
    app.handle_mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: 0,
        row: 0,
        modifiers: KeyModifiers::empty(),
    });
    assert_eq!(app.schedules.selected, 2, "confirmation must own the wheel");
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.pending_schedule_delete.is_none());

    app.deleting_schedule_id = Some("schedule-1".to_string());
    app.handle_key(key(KeyCode::Char('d'))).await.unwrap();
    assert!(app.pending_schedule_delete.is_none());
    assert!(app.status_message.contains("Wait for the current"));
}

#[test]
fn schedule_delete_confirmation_keeps_unicode_target_and_actions_at_minimum_size() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.pending_schedule_delete = Some((
        "schedule-full-id".to_string(),
        "计划🧭e\u{301} very long delete target ".repeat(8),
    ));
    let backend = TestBackend::new(60, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(text.contains("Delete schedule?"));
    // Ratatui stores a blank continuation cell after each double-width
    // glyph; assert the individual glyphs rather than a flat contiguous
    // byte sequence.
    assert!(text.contains('计'));
    assert!(text.contains('划'));
    assert!(text.contains(&format!(
        "{} confirm",
        app.key_hint(ActionContext::ScheduleDeleteConfirm, ActionId::Confirm)
    )));
    assert!(text.contains(&format!(
        "{} cancel",
        app.key_hint(ActionContext::ScheduleDeleteConfirm, ActionId::Reject)
    )));
}

#[test]
fn schedule_form_and_config_editor_keep_inline_errors_actions_and_tail_at_minimum_size() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.schedule_form = Some(ScheduleForm {
        name: "name".to_string(),
        timing: "* * * * *".to_string(),
        prompt: format!("{}PROMPT_TAIL_🧭e\u{301}", "x".repeat(120)),
        field: 3,
        error: Some("Cron is required".to_string()),
        ..Default::default()
    });
    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    for needle in [
        "PROMPT_TAIL_",
        "Cron is required",
        "Enter create",
        "Esc cancel",
    ] {
        assert!(
            text.contains(needle),
            "schedule form missing {needle:?}:\n{text}"
        );
    }

    app.schedule_form = None;
    let mut textarea = TextArea::new(vec!["{ invalid JSON CONFIG_TAIL_🧭".to_string()]);
    apply_textarea_palette(&mut textarea, app.theme);
    app.config_editor = Some(ConfigEditor {
        textarea,
        error: Some("Invalid JSON at line 1".to_string()),
    });
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    for needle in ["CONFIG_TAIL_", "Invalid JSON", "F2 save", "Esc cancel"] {
        assert!(
            text.contains(needle),
            "config editor missing {needle:?}:\n{text}"
        );
    }
}

#[tokio::test]
async fn config_editor_opens_validates_and_cancels() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let plain = |c| KeyEvent::new(c, KeyModifiers::empty());
    let ctrl_s = KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL);

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Config;

    // `e` with no config loaded just posts a status, opens nothing.
    app.handle_key(plain(KeyCode::Char('e'))).await.unwrap();
    assert!(app.config_editor.is_none());

    // With a config, `e` opens the editor prefilled.
    app.config.config = Some(serde_json::json!({ "a": 1 }));
    app.handle_key(plain(KeyCode::Char('e'))).await.unwrap();
    assert!(app.config_editor.is_some());

    // Corrupt the buffer (prepend a stray char) → Ctrl+S must NOT close it.
    app.handle_key(plain(KeyCode::Char('x'))).await.unwrap();
    app.handle_key(ctrl_s).await.unwrap();
    assert!(
        app.config_editor.is_some(),
        "invalid JSON must keep the editor open"
    );
    assert!(
        app.config_editor
            .as_ref()
            .and_then(|editor| editor.error.as_deref())
            .is_some_and(|error| error.contains("Invalid JSON")),
        "validation errors must remain visible inside the editor modal"
    );

    // Esc cancels.
    app.handle_key(plain(KeyCode::Esc)).await.unwrap();
    assert!(app.config_editor.is_none());

    // A clean open + immediate Ctrl+S (buffer is valid) closes the editor.
    app.handle_key(plain(KeyCode::Char('e'))).await.unwrap();
    assert!(app.config_editor.is_some());
    app.handle_key(ctrl_s).await.unwrap();
    assert!(app.config_editor.is_none(), "valid JSON saves and closes");
}

#[tokio::test]
async fn notifications_log_and_badge() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));

    // An error records to the log, mirrors to the status line, bumps badge.
    app.notify(NoticeLevel::Error, "boom");
    assert_eq!(app.notifications.len(), 1);
    assert_eq!(app.status_message, "boom");
    assert_eq!(app.unseen_alerts, 1);

    // Info records but does not bump the alert badge.
    app.notify(NoticeLevel::Info, "just fyi");
    assert_eq!(app.unseen_alerts, 1);
    assert_eq!(app.notifications.len(), 2);

    // Ctrl+L opens the log and clears the badge.
    app.handle_key(KeyEvent::new(KeyCode::Char('l'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.notifications_visible);
    assert_eq!(app.unseen_alerts, 0);

    // Explicit close keys dismiss the overlay; navigation remains inside.
    app.handle_event(AppEvent::Key(KeyEvent::new(
        KeyCode::Char('q'),
        KeyModifiers::empty(),
    )))
    .await
    .unwrap();
    assert!(!app.notifications_visible);
}

#[test]
fn notification_footer_survives_large_terminals_and_deep_scrollback() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    for (width, height) in [(120, 40), (200, 60)] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.notifications_visible = true;
        for index in 0..80 {
            app.notify(
                if index % 2 == 0 {
                    NoticeLevel::Warn
                } else {
                    NoticeLevel::Info
                },
                format!("notification-{index}-{}", "long-unbroken".repeat(10)),
            );
        }
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        for offset in [0, u16::MAX / 2, u16::MAX] {
            app.notification_scroll = offset;
            terminal
                .draw(|frame| crate::ui::render(frame, &app))
                .unwrap();
            let text: String = terminal
                .backend()
                .buffer()
                .content()
                .iter()
                .map(|cell| cell.symbol())
                .collect();
            assert!(
                text.contains(&format!(
                    "{} close",
                    app.key_hint(ActionContext::Notifications, ActionId::Cancel)
                )),
                "{width}x{height}:\n{text}"
            );
        }
    }
}

#[test]
fn full_value_log_distinguishes_same_model_across_providers() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.model = "shared-model".to_string();
    app.chat.provider = Some("provider-b".to_string());
    app.notifications_visible = true;
    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(text.contains("shared-model"));
    assert!(text.contains("model provider"));
    assert!(text.contains("provider-b"));
}

#[test]
fn notifications_log_is_capped() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    for i in 0..250 {
        app.notify(NoticeLevel::Info, format!("n{i}"));
    }
    assert_eq!(app.notifications.len(), 200, "log is capped at 200");
    // Oldest entries are dropped; the newest is retained.
    assert_eq!(app.notifications.last().unwrap().text, "n249");
    assert_eq!(app.notifications.first().unwrap().text, "n50");
}

#[tokio::test]
async fn subagent_lifecycle_tracks_children() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.current_execution_started = true;
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "c1".into(),
        title: Some("research".into()),
    })
    .unwrap();
    assert_eq!(app.chat.sub_agents.len(), 1);
    assert_eq!(app.chat.sub_agents[0].status, "running");

    // Duplicate start is ignored.
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "c1".into(),
        title: None,
    })
    .unwrap();
    assert_eq!(app.chat.sub_agents.len(), 1);

    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "c1".into(),
        status: "completed".into(),
        error: None,
    })
    .unwrap();
    assert_eq!(app.chat.sub_agents[0].status, "completed");

    // Lifecycle events are ordered state transitions. A Start after a
    // terminal placeholder begins the next generation, hydrates its title,
    // and reuses the stable row.
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "c2".into(),
        status: "completed".into(),
        error: None,
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "c2".into(),
        title: Some("late title".into()),
    })
    .unwrap();
    assert_eq!(app.chat.sub_agents.len(), 2);
    assert_eq!(app.chat.sub_agents[1].title.as_deref(), Some("late title"));
    assert_eq!(app.chat.sub_agents[1].status, "running");
    assert!(app.chat.active_child_ids.contains("c2"));
}

#[tokio::test]
async fn parent_completion_opens_composer_while_late_child_watcher_isolated_from_next_turn() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let (event_tx, _event_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);
    app.chat.session_id = Some("parent".to_string());
    app.chat.streaming = true;
    app.chat.current_execution_started = true;
    app.chat.current_turn_id = Some("turn-a".to_string());
    app.chat.current_response = "parent answer".to_string();
    app.sse_task = Some(tokio::spawn(std::future::pending()));
    let old_epoch = app.sse_epoch;
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "child-late".to_string(),
        title: Some("background review".to_string()),
    })
    .unwrap();

    app.handle_sse_event(AgentEvent::Complete {
        usage: TokenUsage {
            prompt_tokens: 1,
            completion_tokens: 1,
            total_tokens: 2,
        },
    })
    .unwrap();

    assert!(!app.chat.streaming, "parent completion opens the send gate");
    assert!(app.chat.parent_terminal_pending);
    assert!(app.sse_task.is_some(), "late-child watcher stays attached");
    assert_eq!(app.chat.messages.last().unwrap().content, "parent answer");

    for character in "next".chars() {
        app.handle_chat_key(key(KeyCode::Char(character)))
            .await
            .unwrap();
    }
    app.handle_chat_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.chat.streaming, "the next turn starts immediately");
    assert!(!app.chat.parent_terminal_pending);
    assert!(
        app.sse_epoch > old_epoch,
        "old watcher generation is retired"
    );
    let turn_b = app.chat.current_turn_id.clone().unwrap();
    app.chat.current_response = "new partial".to_string();

    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "parent".to_string(),
        stream_epoch: old_epoch,
        event: Box::new(AgentEvent::Complete {
            usage: TokenUsage {
                prompt_tokens: 9,
                completion_tokens: 9,
                total_tokens: 18,
            },
        }),
    })
    .unwrap();
    assert!(app.chat.streaming);
    assert_eq!(app.chat.current_turn_id.as_deref(), Some(turn_b.as_str()));
    assert_eq!(app.chat.current_response, "new partial");

    // A replay on the fresh subscription still updates A's durable child
    // row instead of attaching it to B.
    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "parent".to_string(),
        stream_epoch: app.sse_epoch,
        event: Box::new(AgentEvent::SubAgentCompleted {
            child_session_id: "child-late".to_string(),
            status: "completed".to_string(),
            error: None,
        }),
    })
    .unwrap();
    let children = app
        .chat
        .messages
        .iter()
        .flat_map(|message| &message.sub_agents)
        .filter(|child| child.child_session_id == "child-late")
        .collect::<Vec<_>>();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].status, "completed");
    assert!(app.chat.sub_agents.is_empty());
}

#[test]
fn historical_running_child_does_not_hold_a_new_parent_turn_open() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages = vec![
        ChatMessage {
            id: "history:old-parent".to_string(),
            role: MessageRole::Assistant,
            content: "old answer".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: vec![SubAgentDisplay {
                child_session_id: "old-child".to_string(),
                title: Some("old background work".to_string()),
                status: "running_in_background".to_string(),
                error: None,
            }],
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:new-user".to_string(),
            role: MessageRole::User,
            content: "new request".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
    ];
    app.chat.prepare_replay_reconciliation();
    assert!(app.chat.replay_child_ids.contains("old-child"));
    assert!(!app.has_running_subagents());

    // An authoritative Start refreshes the historical child's displayed
    // state, but must not reclassify it as belonging to the new parent
    // turn.
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "old-child".to_string(),
        title: Some("old background work".to_string()),
    })
    .unwrap();
    assert!(!app.has_running_subagents());

    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn:new".to_string());
    app.chat.current_response = "new answer".to_string();
    app.handle_complete(TokenUsage {
        prompt_tokens: 1,
        completion_tokens: 1,
        total_tokens: 2,
    });

    assert!(!app.chat.streaming);
    assert!(!app.chat.parent_terminal_pending);
    assert_eq!(app.status_message, "Ready");
    assert_eq!(app.chat.messages.last().unwrap().content, "new answer");
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "running");
}

#[test]
fn current_turn_child_alone_holds_parent_terminal_until_completion() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.current_execution_started = true;
    app.chat.current_turn_id = Some("turn:current".to_string());
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "current-child".to_string(),
        title: Some("current work".to_string()),
    })
    .unwrap();

    app.handle_complete(TokenUsage {
        prompt_tokens: 1,
        completion_tokens: 1,
        total_tokens: 2,
    });
    assert!(app.chat.parent_terminal_pending);
    assert!(app.chat.active_child_ids.contains("current-child"));

    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "current-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();

    assert!(!app.chat.parent_terminal_pending);
    assert!(app.chat.active_child_ids.is_empty());
    assert_eq!(app.status_message, "Ready");
    let child = app
        .chat
        .messages
        .iter()
        .flat_map(|message| &message.sub_agents)
        .find(|child| child.child_session_id == "current-child")
        .unwrap();
    assert_eq!(child.status, "completed");
}

#[test]
fn supported_subagent_actions_identify_new_child_generations() {
    let exact = |action: serde_json::Value| {
        child_start_intent("Sub_Agent", &action)
            == Some(ChildStartIntent::Exact("reusable-child".to_string()))
    };
    assert!(exact(serde_json::json!({
        "action": "run",
        "child_session_id": "reusable-child"
    })));
    assert!(exact(serde_json::json!({
        "action": "update",
        "child_session_id": "reusable-child",
        "auto_run": true
    })));
    assert!(exact(serde_json::json!({
        "action": "send_message",
        "child_session_id": "reusable-child"
    })));
    assert_eq!(
        child_start_intent(
            "SubAgent",
            &serde_json::json!({"action": "create", "auto_run": true})
        ),
        Some(ChildStartIntent::Any)
    );

    let resident_create = ToolCallDisplay {
        id: "resident-create".to_string(),
        tool_name: "SubAgent".to_string(),
        arguments: serde_json::json!({
            "action": "create",
            "resident_name": "worker",
            "auto_run": true
        })
        .to_string(),
        result: Some(
            serde_json::json!({
                "child_session_id": "reusable-child",
                "status": "running_in_background"
            })
            .to_string(),
        ),
        stream_output: String::new(),
        error: None,
        phase: "complete".to_string(),
    };
    assert_eq!(
        historical_child_start_intent(&resident_create),
        Some(ChildStartIntent::Exact("reusable-child".to_string()))
    );

    for arguments in [
        serde_json::json!({"action": "create", "auto_run": false}),
        serde_json::json!({
            "action": "update",
            "child_session_id": "reusable-child",
            "auto_run": false
        }),
        serde_json::json!({
            "action": "send_message",
            "child_session_id": "reusable-child",
            "auto_run": false
        }),
    ] {
        assert_eq!(child_start_intent("SubAgent", &arguments), None);
    }
}

#[test]
fn completed_child_id_can_begin_a_fresh_rerun_generation() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.current_execution_started = true;
    app.chat.current_turn_id = Some("turn:first-run".to_string());
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "create-call".to_string(),
        tool_name: "SubAgent".to_string(),
        arguments: serde_json::json!({
            "action": "create",
            "title": "worker",
            "prompt": "first task",
            "auto_run": true
        }),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "reusable-child".to_string(),
        title: Some("worker".to_string()),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "create-call".to_string(),
        result: ToolResult {
            success: true,
            result: serde_json::json!({
                "child_session_id": "reusable-child",
                "status": "running_in_background"
            })
            .to_string(),
        },
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "reusable-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();
    app.flush_streaming_output();
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "completed");
    assert!(!app.has_running_subagents());

    // A later Start is itself the authoritative transition into a fresh
    // generation, even if a reconnect no longer has its ToolStart frame.
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "reusable-child".to_string(),
        title: None,
    })
    .unwrap();
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "running");
    assert!(app.has_running_subagents());
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "reusable-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();

    // Reconnecting rebuilds stable current-turn ownership from the
    // completed create result without minting an identity-agnostic intent.
    app.chat.prepare_replay_reconciliation();
    assert!(app.chat.child_start_intents.is_empty());
    assert!(app.chat.replay_expected_child_ids.is_empty());
    assert!(app.chat.current_turn_child_ids.contains("reusable-child"));
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "reusable-child".to_string(),
        title: None,
    })
    .unwrap();
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "running");
    assert!(app.has_running_subagents());
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "reusable-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();

    // The supported `action=run` path still consumes its exact intent once.
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "rerun-call".to_string(),
        tool_name: "SubAgent".to_string(),
        arguments: serde_json::json!({
            "action": "run",
            "child_session_id": "reusable-child"
        }),
    })
    .unwrap();
    assert_eq!(
        app.chat.child_start_intents.get("rerun-call"),
        Some(&ChildStartIntent::Exact("reusable-child".to_string()))
    );
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "reusable-child".to_string(),
        title: Some("worker rerun".to_string()),
    })
    .unwrap();

    assert_eq!(app.chat.messages[0].sub_agents[0].status, "running");
    assert_eq!(
        app.chat.messages[0].sub_agents[0].title.as_deref(),
        Some("worker rerun")
    );
    assert!(app.chat.active_child_ids.contains("reusable-child"));
    assert!(!app.chat.child_start_intents.contains_key("rerun-call"));

    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "reusable-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "completed");
    assert!(!app.has_running_subagents());
}

#[test]
fn resumed_completed_rerun_uses_latest_coalesced_lifecycle() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages = vec![
        ChatMessage {
            id: "history:old-parent".to_string(),
            role: MessageRole::Assistant,
            content: "old result".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: vec![SubAgentDisplay {
                child_session_id: "reusable-child".to_string(),
                title: Some("worker".to_string()),
                // History's completed waiting-for-children result globally
                // upserts this stable row even though it remains physically
                // attached to the old assistant turn.
                status: "queued".to_string(),
                error: None,
            }],
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:new-user".to_string(),
            role: MessageRole::User,
            content: "retry the worker".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:rerun-round".to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            tool_calls: vec![ToolCallDisplay {
                id: "rerun-call".to_string(),
                tool_name: "SubAgent".to_string(),
                arguments: serde_json::json!({
                    "action": "run",
                    "child_session_id": "reusable-child"
                })
                .to_string(),
                result: None,
                stream_output: String::new(),
                error: None,
                phase: "complete".to_string(),
            }],
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
    ];
    app.chat.messages[2].tool_calls[0].result = Some(
        serde_json::json!({
            "child_session_id": "reusable-child",
            "status": "queued",
            "waiting_for_children": true
        })
        .to_string(),
    );
    app.chat.prepare_replay_reconciliation();
    assert!(app.has_running_subagents());
    assert!(app
        .chat
        .replay_expected_child_ids
        .contains("reusable-child"));
    assert!(app.chat.child_start_intents.is_empty());

    // The server coalesces every older lifecycle generation for this
    // stable id, so reconnect receives only the current Start.
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "reusable-child".to_string(),
        title: Some("worker retry".to_string()),
    })
    .unwrap();

    assert_eq!(app.chat.messages[0].sub_agents[0].status, "running");
    assert_eq!(
        app.chat.messages[0].sub_agents[0].title.as_deref(),
        Some("worker retry")
    );
    assert!(app.chat.active_child_ids.contains("reusable-child"));

    // The latest terminal transition retires active state.
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "reusable-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();
    assert!(!app.has_running_subagents());
    assert!(app.chat.replay_expected_child_ids.is_empty());
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "completed");
}

#[test]
fn pending_resident_create_keeps_any_intent_through_old_terminal_snapshot() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages = vec![
        ChatMessage {
            id: "history:old-parent".to_string(),
            role: MessageRole::Assistant,
            content: "old resident result".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: vec![SubAgentDisplay {
                child_session_id: "resident-child".to_string(),
                title: Some("resident worker".to_string()),
                status: "completed".to_string(),
                error: None,
            }],
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:new-user".to_string(),
            role: MessageRole::User,
            content: "reuse resident".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:pending-resident-create".to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            tool_calls: vec![ToolCallDisplay {
                id: "resident-create".to_string(),
                tool_name: "SubAgent".to_string(),
                arguments: serde_json::json!({
                    "action": "create",
                    "resident_name": "worker",
                    "prompt": "next task",
                    "auto_run": true
                })
                .to_string(),
                result: None,
                stream_output: String::new(),
                error: None,
                phase: "pending".to_string(),
            }],
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
    ];
    app.chat.prepare_replay_reconciliation();
    assert!(app.chat.replay_expected_child_ids.is_empty());
    assert_eq!(
        app.chat.child_start_intents.get("resident-create"),
        Some(&ChildStartIntent::Any)
    );

    // If the new enqueue has not emitted Start yet, the coalesced replay
    // can still contain C1 from the prior resident generation. It must not
    // consume the pending create's identity-agnostic authorization.
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "resident-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();
    assert!(app.chat.child_start_intents.contains_key("resident-create"));

    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "resident-child".to_string(),
        title: Some("resident worker rerun".to_string()),
    })
    .unwrap();
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "running");
    assert!(app.chat.active_child_ids.contains("resident-child"));
    assert!(app.chat.child_start_intents.is_empty());
    assert!(app.chat.current_turn_child_ids.contains("resident-child"));

    // A subscribe/snapshot overlap used to be able to produce
    // S2(snapshot), C1(buffered), S2(buffered). Current-turn ownership is
    // stable across the transient terminal frame, so the last transition
    // wins even though the Any intent was already consumed by the first
    // Start.
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "resident-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();
    assert!(!app.chat.active_child_ids.contains("resident-child"));
    assert!(app.chat.current_turn_child_ids.contains("resident-child"));
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "resident-child".to_string(),
        title: Some("resident worker rerun".to_string()),
    })
    .unwrap();
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "running");
    assert!(app.chat.active_child_ids.contains("resident-child"));

    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "resident-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();
    assert_eq!(app.chat.messages[0].sub_agents[0].status, "completed");
    assert!(!app.has_running_subagents());
}

#[test]
fn replayed_active_child_does_not_consume_pending_resident_create() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages = vec![
        ChatMessage {
            id: "history:old-parent".to_string(),
            role: MessageRole::Assistant,
            content: "resident history".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: vec![
                SubAgentDisplay {
                    child_session_id: "active-child".to_string(),
                    title: Some("active worker".to_string()),
                    status: "running_in_background".to_string(),
                    error: None,
                },
                SubAgentDisplay {
                    child_session_id: "resident-child".to_string(),
                    title: Some("resident worker".to_string()),
                    status: "completed".to_string(),
                    error: None,
                },
            ],
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:new-user".to_string(),
            role: MessageRole::User,
            content: "continue both workers".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:active-round".to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            tool_calls: vec![
                ToolCallDisplay {
                    id: "active-run".to_string(),
                    tool_name: "SubAgent".to_string(),
                    arguments: serde_json::json!({
                        "action": "run",
                        "child_session_id": "active-child"
                    })
                    .to_string(),
                    result: Some(
                        serde_json::json!({
                            "child_session_id": "active-child",
                            "status": "running_in_background",
                            "waiting_for_children": true
                        })
                        .to_string(),
                    ),
                    stream_output: String::new(),
                    error: None,
                    phase: "complete".to_string(),
                },
                ToolCallDisplay {
                    id: "resident-create".to_string(),
                    tool_name: "SubAgent".to_string(),
                    arguments: serde_json::json!({
                        "action": "create",
                        "resident_name": "worker",
                        "prompt": "next task",
                        "auto_run": true
                    })
                    .to_string(),
                    result: None,
                    stream_output: String::new(),
                    error: None,
                    phase: "pending".to_string(),
                },
            ],
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
    ];
    app.chat.prepare_replay_reconciliation();
    assert!(app.chat.replay_expected_child_ids.contains("active-child"));
    assert!(app.chat.active_child_ids.contains("active-child"));
    assert_eq!(
        app.chat.child_start_intents.get("resident-create"),
        Some(&ChildStartIntent::Any)
    );

    // The coalesced Start for an already known active child must not take
    // the identity-agnostic authorization owned by the resident create.
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "active-child".to_string(),
        title: Some("active worker".to_string()),
    })
    .unwrap();
    assert_eq!(
        app.chat.child_start_intents.get("resident-create"),
        Some(&ChildStartIntent::Any)
    );

    // The following Start is the pending resident generation and may now
    // consume the Any intent, reviving its physically older terminal row.
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "resident-child".to_string(),
        title: Some("resident worker rerun".to_string()),
    })
    .unwrap();
    let resident = app
        .chat
        .messages
        .iter()
        .flat_map(|message| &message.sub_agents)
        .find(|child| child.child_session_id == "resident-child")
        .unwrap();
    assert_eq!(resident.status, "running");
    assert!(app.chat.active_child_ids.contains("resident-child"));
    assert!(app.chat.child_start_intents.is_empty());

    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "resident-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();
    let resident = app
        .chat
        .messages
        .iter()
        .flat_map(|message| &message.sub_agents)
        .find(|child| child.child_session_id == "resident-child")
        .unwrap();
    assert_eq!(resident.status, "completed");
    assert!(!app.chat.active_child_ids.contains("resident-child"));
    assert!(app.chat.active_child_ids.contains("active-child"));
}

#[test]
fn resumed_latest_turn_child_holds_parent_terminal_until_completion() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages = vec![
        ChatMessage {
            id: "history:latest-user".to_string(),
            role: MessageRole::User,
            content: "run background work".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:active-parent".to_string(),
            role: MessageRole::Assistant,
            content: "parent answer".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: vec![SubAgentDisplay {
                child_session_id: "resumed-child".to_string(),
                title: Some("background work".to_string()),
                status: "running_in_background".to_string(),
                error: None,
            }],
            image_count: 0,
            terminal_status: None,
        },
    ];
    app.chat.prepare_replay_reconciliation();
    assert!(app.chat.active_child_ids.contains("resumed-child"));

    app.chat.streaming = true;
    app.chat.current_turn_id = Some("session:active".to_string());
    app.handle_complete(TokenUsage {
        prompt_tokens: 1,
        completion_tokens: 1,
        total_tokens: 2,
    });
    assert!(app.chat.parent_terminal_pending);

    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "resumed-child".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();

    assert!(!app.chat.parent_terminal_pending);
    assert!(app.chat.active_child_ids.is_empty());
    assert_eq!(app.chat.messages[1].sub_agents[0].status, "completed");
}

/// Parallel tool calls: a `ToolComplete` must land on the entry whose
/// `tool_call_id` it names, not on whichever entry is last in the list.
#[tokio::test]
async fn tool_events_pair_by_id_not_position() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "a".into(),
        tool_name: "Read".into(),
        arguments: serde_json::json!({}),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "b".into(),
        tool_name: "Write".into(),
        arguments: serde_json::json!({}),
    })
    .unwrap();

    // "b" was started most recently (last in the list), but the Complete
    // event names "a" — position-based pairing would wrongly land this on
    // "b".
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "a".into(),
        result: ToolResult {
            success: true,
            result: "a-result".into(),
        },
    })
    .unwrap();

    let calls = &app.chat.current_tool_calls;
    assert_eq!(calls.len(), 2, "no entry is dropped or duplicated");
    let a = calls.iter().find(|t| t.id == "a").unwrap();
    let b = calls.iter().find(|t| t.id == "b").unwrap();
    assert_eq!(a.result.as_deref(), Some("a-result"));
    assert_eq!(a.phase, "complete");
    assert!(b.result.is_none(), "b's result must be untouched");
    assert_eq!(b.phase, "running", "b must still be running");
}

#[test]
fn completed_history_tool_id_can_be_reused_by_a_new_turn() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages.push(ChatMessage {
        id: "history:old-tool".to_string(),
        role: MessageRole::Assistant,
        content: String::new(),
        tool_calls: vec![ToolCallDisplay {
            id: "provider-reused-id".to_string(),
            tool_name: "Read".to_string(),
            arguments: "{\"path\":\"old\"}".to_string(),
            result: Some("old result".to_string()),
            stream_output: String::new(),
            error: None,
            phase: "complete".to_string(),
        }],
        reasoning: None,
        sub_agents: Vec::new(),
        image_count: 0,
        terminal_status: None,
    });
    app.chat.prepare_replay_reconciliation();
    assert!(!app.chat.replay_tool_ids.contains("provider-reused-id"));
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn:new".to_string());

    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "provider-reused-id".to_string(),
        tool_name: "Write".to_string(),
        arguments: serde_json::json!({ "path": "new" }),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "provider-reused-id".to_string(),
        result: ToolResult {
            success: true,
            result: "new result".to_string(),
        },
    })
    .unwrap();

    let old = &app.chat.messages[0].tool_calls[0];
    assert_eq!(old.tool_name, "Read");
    assert_eq!(old.result.as_deref(), Some("old result"));
    let current = &app.chat.current_tool_calls[0];
    assert_eq!(current.tool_name, "Write");
    assert_eq!(current.result.as_deref(), Some("new result"));
}

#[test]
fn sealed_live_tool_id_can_be_reused_by_the_next_round() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn:first-round".to_string());
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "provider-reused-id".to_string(),
        tool_name: "Read".to_string(),
        arguments: serde_json::json!({ "path": "old" }),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "provider-reused-id".to_string(),
        result: ToolResult {
            success: true,
            result: "old result".to_string(),
        },
    })
    .unwrap();

    // A following round can legally reuse a provider tool-call id, and its
    // ToolToken may race ahead of ToolStart. The terminal first-round row
    // must be sealed before the new call starts.
    app.handle_sse_event(AgentEvent::ToolToken {
        tool_call_id: "provider-reused-id".to_string(),
        content: "new partial".to_string(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "provider-reused-id".to_string(),
        tool_name: "Write".to_string(),
        arguments: serde_json::json!({ "path": "new" }),
    })
    .unwrap();

    assert_eq!(app.chat.messages.len(), 1);
    let old = &app.chat.messages[0].tool_calls[0];
    assert_eq!(old.tool_name, "Read");
    assert_eq!(old.result.as_deref(), Some("old result"));
    assert!(!app.chat.replay_tool_ids.contains("provider-reused-id"));
    assert_eq!(app.chat.current_tool_calls.len(), 1);
    assert_eq!(app.chat.current_tool_calls[0].tool_name, "Write");
    assert_eq!(app.chat.current_tool_calls[0].phase, "running");
    assert_eq!(app.chat.current_tool_calls[0].stream_output, "new partial");
}

#[test]
fn failed_tool_complete_uses_error_state_in_live_reducer() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "failed".into(),
        tool_name: "Bash".into(),
        arguments: serde_json::json!({ "cmd": "false" }),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "failed".into(),
        result: ToolResult {
            success: false,
            result: "exit status 1".into(),
        },
    })
    .unwrap();

    let tool = &app.chat.current_tool_calls[0];
    assert_eq!(tool.phase, "error");
    assert_eq!(tool.error.as_deref(), Some("exit status 1"));
    assert!(tool.result.is_none());
}

#[tokio::test]
async fn structured_reducer_routes_interleaved_tools_and_persists_children() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent".to_string());
    app.chat.streaming = true;
    app.chat.current_execution_started = true;
    app.chat.auto_scroll = false;
    app.chat.scroll_offset = 7;

    // Output may precede Start. The later Start hydrates the same stable
    // tool block instead of creating a duplicate or leaking into markdown.
    app.handle_sse_event(AgentEvent::ToolToken {
        tool_call_id: "b".into(),
        content: "b0\n".into(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "a".into(),
        tool_name: "Read".into(),
        arguments: serde_json::json!({ "path": "a" }),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolToken {
        tool_call_id: "a".into(),
        content: "a0\n".into(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "b".into(),
        tool_name: "Shell".into(),
        arguments: serde_json::json!({ "cmd": "pwd" }),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolToken {
        tool_call_id: "b".into(),
        content: "b1".into(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ReasoningToken {
        content: "long-lived reasoning".into(),
    })
    .unwrap();
    for (id, title) in [("c1", "research"), ("c2", "review")] {
        app.handle_sse_event(AgentEvent::SubAgentStarted {
            child_session_id: id.into(),
            title: Some(title.into()),
        })
        .unwrap();
    }
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "c1".into(),
        status: "completed".into(),
        error: None,
    })
    .unwrap();

    assert!(app.chat.current_response.is_empty());
    assert_eq!(app.chat.current_tool_calls.len(), 2);
    let b = app
        .chat
        .current_tool_calls
        .iter()
        .find(|tool| tool.id == "b")
        .unwrap();
    assert_eq!(b.tool_name, "Shell");
    assert_eq!(b.stream_output, "b0\nb1");
    assert_eq!(app.chat.scroll_offset, 7, "absolute anchor is retained");
    assert!(app.chat.unseen_updates >= 9);

    let live_ids = app
        .conversation_blocks()
        .into_iter()
        .map(|block| block.id)
        .collect::<Vec<_>>();
    for suffix in [":tool:a", ":tool:b", ":subagent:c1", ":subagent:c2"] {
        assert!(live_ids.iter().any(|actual| actual.ends_with(suffix)));
    }

    app.chat.current_terminal_status = Some("completed".to_string());
    app.finalize_streaming();
    let completed = app.chat.messages.last().unwrap();
    assert_eq!(completed.tool_calls.len(), 2);
    assert_eq!(completed.sub_agents.len(), 2);
    assert_eq!(completed.reasoning.as_deref(), Some("long-lived reasoning"));
    assert_eq!(completed.terminal_status.as_deref(), Some("completed"));
    assert!(app.chat.sub_agents.is_empty());

    let completed_ids = app
        .conversation_blocks()
        .into_iter()
        .map(|block| block.id)
        .collect::<Vec<_>>();
    for live_id in live_ids
        .iter()
        .filter(|id| id.contains(":tool:") || id.contains(":subagent:"))
    {
        assert!(
            completed_ids.iter().any(|actual| actual == live_id),
            "live block id must survive finalization: {live_id}"
        );
    }
}

#[test]
fn live_tool_round_then_final_round_matches_real_split_history_order() {
    use crate::api::types::{HistoryFunctionCall, HistoryMessage, HistoryToolCall};

    let mapped = map_history(vec![
        HistoryMessage {
            id: "history-round-1".to_string(),
            role: "assistant".to_string(),
            content: "before tool".to_string(),
            tool_calls: Some(vec![HistoryToolCall {
                id: "call-1".to_string(),
                function: HistoryFunctionCall {
                    name: "Read".to_string(),
                    arguments: "{\"path\":\"a\"}".to_string(),
                },
            }]),
            ..Default::default()
        },
        HistoryMessage {
            role: "tool".to_string(),
            content: "tool result".to_string(),
            tool_call_id: Some("call-1".to_string()),
            tool_success: Some(true),
            ..Default::default()
        },
        HistoryMessage {
            id: "history-round-2".to_string(),
            role: "assistant".to_string(),
            content: "final answer".to_string(),
            ..Default::default()
        },
    ]);

    let mut history_app = App::new(BambooClient::new("http://127.0.0.1:0"));
    history_app.chat.messages = mapped;
    let mut live_app = App::new(BambooClient::new("http://127.0.0.1:0"));
    live_app.chat.streaming = true;
    live_app.chat.current_turn_id = Some("live-round-1".to_string());
    live_app
        .handle_sse_event(AgentEvent::Token {
            content: "before tool".to_string(),
        })
        .unwrap();
    live_app
        .handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: "call-1".to_string(),
            tool_name: "Read".to_string(),
            arguments: serde_json::json!({ "path": "a" }),
        })
        .unwrap();
    live_app
        .handle_sse_event(AgentEvent::ToolComplete {
            tool_call_id: "call-1".to_string(),
            result: ToolResult {
                success: true,
                result: "tool result".to_string(),
            },
        })
        .unwrap();
    live_app
        .handle_sse_event(AgentEvent::Token {
            content: "final answer".to_string(),
        })
        .unwrap();
    live_app.chat.streaming = false;

    assert_eq!(live_app.chat.messages.len(), 1);
    assert_eq!(live_app.chat.messages[0].content, "before tool");
    assert_eq!(live_app.chat.messages[0].tool_calls.len(), 1);
    assert_eq!(live_app.chat.current_response, "final answer");

    let describe = |app: &App| {
        app.conversation_blocks()
            .into_iter()
            .filter_map(|block| match block.kind {
                ConversationBlockKind::AssistantMarkdown { content, .. } => {
                    Some(format!("assistant:{content}"))
                }
                ConversationBlockKind::ToolCall { tool, .. } => Some(format!(
                    "tool:{}:{}:{}",
                    tool.id,
                    tool.tool_name,
                    tool.display_output()
                )),
                ConversationBlockKind::TerminalStatus(_) => None,
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(describe(&live_app), describe(&history_app));
    let live_tool_id = live_app
        .conversation_blocks()
        .into_iter()
        .find(|block| matches!(block.kind, ConversationBlockKind::ToolCall { .. }))
        .unwrap()
        .id;
    assert!(live_tool_id.ends_with(":tool:call-1"));
}

#[test]
fn long_single_line_tool_tokens_remain_bounded_scrollable_and_lossless() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    let output = "界".repeat(120);
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "visual".into(),
        tool_name: "Read".into(),
        arguments: serde_json::json!({}),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolToken {
        tool_call_id: "visual".into(),
        content: output.clone(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "visual".into(),
        result: ToolResult {
            success: true,
            result: String::new(),
        },
    })
    .unwrap();

    let turn_id = app.chat.current_turn_id.clone().unwrap();
    let block_id = tool_block_id(&turn_id, "visual");
    app.chat.block_ui.get_mut(&block_id).unwrap().expanded = true;
    app.chat.focused_block = Some(block_id.clone());
    app.chat.content_width.set(20);
    let copied = app
        .conversation_blocks()
        .into_iter()
        .find(|block| block.id == block_id)
        .unwrap()
        .copy_text();
    app.scroll_focused_block(1);

    assert_eq!(app.chat.block_ui[&block_id].scroll, 1);
    assert_eq!(
        app.chat.current_tool_calls[0].display_output(),
        output,
        "an empty terminal result must not discard streamed tool output"
    );
    assert!(
        copied.ends_with(&output),
        "copy uses the full payload rather than the bounded viewport"
    );
    assert!(
        inspector_lines(&output, 17).len() > CONVERSATION_DETAIL_VIEWPORT,
        "a long no-newline payload must be scrollable by visual rows"
    );
}

#[test]
fn inspector_wrap_cache_reuses_large_static_payload_across_redraws() {
    let app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let payload = "界🙂payload".repeat(32_768);

    let (total, first) = app
        .chat
        .inspector_slice("large:tool:output", &payload, 72, 0, 10);
    assert!(total > 10);
    assert_eq!(first.len(), 10);
    assert_eq!(app.chat.inspector_cache_builds.get(), 1);

    for start in [0, 1, 25, total.saturating_sub(10)] {
        let (_, window) = app
            .chat
            .inspector_slice("large:tool:output", &payload, 72, start, 10);
        assert!(!window.is_empty());
    }
    assert_eq!(
        app.chat.inspector_cache_builds.get(),
        1,
        "fixed redraws and viewport scrolling must not rewrap the full payload"
    );

    app.chat
        .inspector_slice("large:tool:output", &payload, 71, 0, 10);
    assert_eq!(app.chat.inspector_cache_builds.get(), 2);
}

#[tokio::test]
async fn streaming_composer_draft_survives_terminal_modal_tab_picker_and_reconnect() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent".to_string());
    app.chat.streaming = true;
    for character in ['j', 'k', 'g', 'G', ' ', '草', '稿'] {
        app.handle_chat_key(key(KeyCode::Char(character)))
            .await
            .unwrap();
    }
    app.handle_chat_key(key(KeyCode::Enter)).await.unwrap();
    let exact = "jkgG 草稿";
    assert_eq!(app.chat.textarea.lines().join("\n"), exact);
    assert!(app.chat.messages.is_empty(), "Enter must not steer mid-run");
    assert!(app.status_message.contains("draft preserved"));

    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "Approve?".into(),
        options: Some(vec!["yes".into(), "no".into()]),
        tool_call_id: Some("q1".into()),
        tool_name: Some("Shell".into()),
        allow_custom: true,
        source: Some("approval".into()),
    })
    .unwrap();
    app.handle_question_key(key(KeyCode::Esc)).await.unwrap();
    assert_eq!(app.chat.textarea.lines().join("\n"), exact);

    app.handle_key(key(KeyCode::Tab)).await.unwrap();
    app.handle_key(key(KeyCode::BackTab)).await.unwrap();
    assert_eq!(app.tab, Tab::Chat);
    assert_eq!(app.chat.textarea.lines().join("\n"), exact);

    // A transport loss keeps both the active-run gate and the draft.
    app.handle_session_sse_event(SessionSseEvent::TransportFailed {
        session_id: "parent".to_string(),
        stream_epoch: app.sse_epoch,
        message: "gone".to_string(),
    })
    .unwrap();
    assert_eq!(app.chat.textarea.lines().join("\n"), exact);

    app.chat.current_terminal_status = Some("cancelled".to_string());
    app.finalize_streaming();
    assert_eq!(app.chat.textarea.lines().join("\n"), exact);

    // Idle picker round-trip also leaves the exact textarea and cursor.
    let cursor = app.chat.textarea.cursor();
    app.open_model_picker();
    app.close_model_picker();
    assert_eq!(app.chat.textarea.lines().join("\n"), exact);
    assert_eq!(app.chat.textarea.cursor(), cursor);
}

#[test]
fn expanding_one_block_does_not_change_siblings_or_the_new_block_default() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    for id in ["a", "b"] {
        app.handle_sse_event(AgentEvent::ToolStart {
            tool_call_id: id.into(),
            tool_name: "Read".into(),
            arguments: serde_json::json!({}),
        })
        .unwrap();
    }
    let turn_id = app.chat.current_turn_id.clone().unwrap();
    let tool_a = tool_block_id(&turn_id, "a");
    let tool_b = tool_block_id(&turn_id, "b");
    app.chat.focused_block = Some(tool_a.clone());
    app.toggle_conversation_details();
    assert!(app.chat.block_ui[&tool_a].expanded);
    assert!(!app.chat.block_ui[&tool_b].expanded);

    app.chat.messages.push(ChatMessage {
        id: "user-1".to_string(),
        role: MessageRole::User,
        content: "plain message".to_string(),
        tool_calls: Vec::new(),
        reasoning: None,
        sub_agents: Vec::new(),
        image_count: 0,
        terminal_status: None,
    });
    app.chat.focused_block = Some("user-1:user".to_string());
    app.toggle_conversation_details();
    assert!(
        !app.chat.expand_tools,
        "a selected non-detail block must not mutate the future default"
    );

    app.chat.focused_block = None;
    app.toggle_conversation_details();
    assert!(app.chat.expand_tools, "future-block default toggled");
    assert!(!app.chat.block_ui[&tool_b].expanded);
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "c".into(),
        tool_name: "Read".into(),
        arguments: serde_json::json!({}),
    })
    .unwrap();
    assert!(app.chat.block_ui[&tool_block_id(&turn_id, "c")].expanded);
}

#[test]
fn reasoning_only_and_subagent_only_turns_are_not_dropped() {
    let mut reasoning = App::new(BambooClient::new("http://127.0.0.1:0"));
    reasoning.chat.streaming = true;
    reasoning.chat.current_reasoning = "private chain".to_string();
    reasoning.chat.current_terminal_status = Some("completed".to_string());
    reasoning.finalize_streaming();
    assert_eq!(reasoning.chat.messages.len(), 1);
    assert_eq!(
        reasoning.chat.messages[0].reasoning.as_deref(),
        Some("private chain")
    );

    let mut child = App::new(BambooClient::new("http://127.0.0.1:0"));
    child.chat.streaming = true;
    child.chat.sub_agents.push(SubAgentDisplay {
        child_session_id: "child-only".to_string(),
        title: Some("worker".to_string()),
        status: "completed".to_string(),
        error: None,
    });
    child.chat.current_terminal_status = Some("completed".to_string());
    child.finalize_streaming();
    assert_eq!(child.chat.messages.len(), 1);
    assert_eq!(child.chat.messages[0].sub_agents.len(), 1);
}

#[tokio::test]
async fn detached_scroll_accumulates_unseen_until_one_action_jump() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.auto_scroll = false;
    app.chat.scroll_offset = 11;
    app.chat.max_scroll.set(40);
    app.handle_sse_event(AgentEvent::Token {
        content: "new markdown".into(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ReasoningToken {
        content: "new reasoning".into(),
    })
    .unwrap();
    assert_eq!(app.chat.scroll_offset, 11);
    assert_eq!(app.chat.unseen_updates, 2);
    app.chat.focused_block = Some("any-focused-block".to_string());
    app.handle_chat_key(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.chat.auto_scroll);
    assert_eq!(app.chat.unseen_updates, 0);
    assert_eq!(app.chat.scroll_offset, 40);
}

#[tokio::test]
async fn stale_block_focus_does_not_consume_the_next_composer_key() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.focused_block = Some("removed:question".to_string());

    app.handle_chat_key(key(KeyCode::Char('草'))).await.unwrap();

    assert!(app.chat.focused_block.is_none());
    assert_eq!(app.chat.textarea.lines(), &["草"]);
}

/// A `ToolComplete` for an id with no matching `ToolStart` is surfaced as
/// a fixed placeholder because its result has no verified tool identity.
#[tokio::test]
async fn tool_complete_for_unknown_id_inserts_defensively() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "ghost".into(),
        result: ToolResult {
            success: true,
            result: "surprise".into(),
        },
    })
    .unwrap();

    assert_eq!(app.chat.current_tool_calls.len(), 1);
    let tc = &app.chat.current_tool_calls[0];
    assert_eq!(tc.id, "ghost");
    assert_eq!(tc.tool_name, "unknown");
    assert_eq!(tc.result.as_deref(), Some("Tool result hidden"));
    assert_eq!(tc.phase, "complete");
}

fn test_chat_start(session_id: &str, status: &str) -> crate::api::ChatStart {
    crate::api::ChatStart {
        response: serde_json::from_value(serde_json::json!({
            "session_id": session_id, "status": status, "stream_url": "/events",
            "run_id": "specific-run", "message_id": "input-1",
            "start_error": { "message": "connection refused", "http_status": 503 }
        }))
        .unwrap(),
        project_id: None,
    }
}

#[tokio::test]
async fn queued_input_waits_for_its_answer_without_adopting_a_previous_terminal_or_a_successor() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut app = App::new(BambooClient::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    )));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.begin_chat_turn("queued".into(), 0);
    let server = tokio::spawn(async move {
        for payload in [
            r#"{"session_id":"s1","cursor_found":false,"is_delta":false,"truncated":false,"total_message_count":0,"messages":[]}"#,
            r#"{"session_id":"s1","is_delta":false,"messages":[{"id":"prior","role":"assistant","content":"older"}]}"#,
            r#"{"session_id":"s1","is_delta":true,"messages":[{"id":"tool","role":"assistant","content":"working","tool_calls":[{"id":"tool","function":{"name":"run","arguments":"{}"}}]}]}"#,
            r#"{"session_id":"s1","is_delta":true,"messages":[{"id":"answer","role":"assistant","content":"queued answer"},{"id":"later","role":"user","content":""},{"id":"other","role":"assistant","content":"successor answer"}]}"#,
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(
                read_test_http_path(&mut socket).await,
                "/api/v1/history/s1?since_message_id=input-1&require_cursor=true"
            );
            respond_test_http(&mut socket, "application/json", payload).await;
            if payload.contains("tool_calls") {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert_eq!(
                    read_test_http_path(&mut socket).await,
                    "/api/v1/respond/s1/pending"
                );
                respond_test_http(&mut socket,"application/json", r#"{"has_pending_question":true,"tool_call_id":"older","question":"Previous turn?"}"#).await;
            }
        }
    });
    let mut receipt = test_chat_start("s1", "queued").response;
    receipt.run_id = None;
    app.accept_chat_start(receipt);
    assert!(app.chat.streaming);
    assert!(app.sse_rx.is_none());
    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(event).await.unwrap();
    assert!(!app.chat.streaming);
    assert_eq!(app.chat.messages.len(), 2);
    assert_eq!(app.chat.messages[1].content, "queued answer");
    server.await.unwrap();
}

#[tokio::test]
async fn queued_input_reopens_its_own_pending_question() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut app = App::new(BambooClient::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    )));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.begin_chat_turn("queued".into(), 0);
    let server = tokio::spawn(async move {
        for (path, body) in [
            (
                "/api/v1/history/s1?since_message_id=input-1&require_cursor=true",
                r#"{"session_id":"s1","is_delta":true,"messages":[{"role":"assistant","tool_calls":[{"id":"ask-this","function":{"name":"ask_user","arguments":"{}"}}]}]}"#,
            ),
            (
                "/api/v1/respond/s1/pending",
                r#"{"has_pending_question":true,"tool_call_id":"ask-this","question":"Choose a plan","options":["A","B"]}"#,
            ),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(read_test_http_path(&mut socket).await, path);
            respond_test_http(&mut socket, "application/json", body).await;
        }
    });
    app.accept_chat_start(test_chat_start("s1", "queued").response);
    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(event).await.unwrap();
    assert!(app.chat.streaming);
    assert!(app.chat.queued_chat_input.is_none());
    assert!(app.sse_task.is_some());
    assert_eq!(
        app.pending_question
            .as_ref()
            .unwrap()
            .tool_call_id
            .as_deref(),
        Some("ask-this")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn stop_while_waiting_for_a_queued_reply_only_detaches_the_observer() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.begin_chat_turn("queued".into(), 0);
    app.accept_chat_start(test_chat_start("s1", "queued").response);
    assert!(app.chat.queued_chat_input.is_some());
    assert!(!app.attach_stream("s1".into()));
    app.stop_streaming();
    assert!(!app.chat.streaming);
    assert!(app.sse_task.is_none());
    assert!(app.chat.stop_requested_turn_id.is_none());
    assert_eq!(app.chat.messages.len(), 1);
}

#[tokio::test]
async fn receipt_only_chat_reads_its_own_history_without_opening_a_live_stream() {
    for (status, phase) in [
        ("completed", RunPhase::Completed),
        ("accepted", RunPhase::Completed),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut app = App::new(BambooClient::new(&format!(
            "http://{}",
            listener.local_addr().unwrap()
        )));
        let (tx, mut rx) = mpsc::unbounded_channel();
        app.event_tx = Some(tx);
        app.begin_chat_turn("original".into(), 0);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(
                read_test_http_path(&mut socket).await,
                "/api/v1/history/s1?since_message_id=input-1&require_cursor=true"
            );
            respond_test_http(&mut socket, "application/json", r#"{"session_id":"s1","is_delta":true,"messages":[{"id":"a","role":"assistant","content":"original receipt answer"}]}"#).await;
        });
        let mut receipt = test_chat_start("s1", status).response;
        receipt.run_id = None;
        app.accept_chat_start(receipt);
        assert_eq!(app.chat.streaming, status == "accepted");
        assert!(app.sse_rx.is_none());
        let history = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        app.handle_event(history).await.unwrap();
        assert_eq!(app.chat.run_status.phase, phase);
        assert_eq!(
            app.chat.messages.last().unwrap().content,
            "original receipt answer"
        );
        server.await.unwrap();
    }
}

#[tokio::test]
async fn accepted_input_retains_its_session_and_reports_start_failure() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let turn_id = app.begin_chat_turn("accepted message".into(), 0);
    app.handle_event(AppEvent::ChatStarted {
        context_id: app.chat.context_id,
        turn_id,
        result: Ok(test_chat_start("s1", "start_failed")),
    })
    .await
    .unwrap();

    assert!(!app.chat.streaming);
    assert_eq!(app.chat.session_id.as_deref(), Some("s1"));
    assert_eq!(app.chat.messages[0].content, "accepted message");
    assert!(app
        .notifications
        .last()
        .unwrap()
        .text
        .contains("connection refused"));
    assert!(app.sse_task.is_none());
}

#[tokio::test]
async fn rejected_loop_command_preserves_the_exact_composer_draft() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("current-session".to_string());
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("current-turn".to_string());
    app.install_command_draft("  /loop 每五分钟检查 CI\n这行也要保留".to_string());
    let original = ComposerSnapshot::capture(&app.chat);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.handle_chat_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_chat_key(key(KeyCode::Enter)).await.unwrap();
    assert!(original.still_matches(&app.chat));
    assert_eq!(
        app.status_message,
        "Loop command is still pending — draft preserved"
    );

    let result = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        &result,
        AppEvent::LoopChatFinished { result: Err(_), .. }
    ));
    app.handle_event(result).await.unwrap();

    assert!(original.still_matches(&app.chat));
    assert!(app.chat.pending_loop_composer.is_none());
    assert_eq!(app.chat.current_turn_id.as_deref(), Some("current-turn"));
    assert!(app.chat.streaming);
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn active_loop_watches_successive_occurrences_without_executing() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.chat.session_id = Some("loop-session".to_string());
    app.install_command_draft("/loop check CI".to_string());
    app.chat.pending_loop_composer = Some(ComposerSnapshot::capture(&app.chat));
    let response = |state: &str| {
        serde_json::from_value(serde_json::json!({
            "session_id": "loop-session",
            "stream_url": "/api/v1/events/loop-session",
            "status": "accepted",
            "loop_command": {
                "should_execute": false,
                "loop": { "id": "loop-1", "state": state }
            }
        }))
        .unwrap()
    };
    let acknowledgment = |app: &App, state: &str| AppEvent::LoopChatFinished {
        context_id: app.chat.context_id,
        session_id: app.chat.session_id.clone(),
        message: "/loop".to_string(),
        result: Ok(response(state)),
    };
    app.handle_event(acknowledgment(&app, "scheduled"))
        .await
        .unwrap();
    app.install_command_draft("A newer draft".to_string());

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let completed = r#"{"session":{"id":"loop-session","last_run_status":"completed"}}"#;
        for (path, contents) in [
            (
                "/api/v1/sessions/loop-session/loop",
                r#"{"session_id":"loop-session","loop":{"id":"loop-1","state":"scheduled","last_run_id":"first","last_run_status":"completed"}}"#,
            ),
            ("/api/v1/sessions/loop-session", completed),
            (
                "/api/v1/history/loop-session",
                r#"{"session_id":"loop-session","messages":[{"id":"first-reply","role":"assistant","content":"First scheduled reply"}]}"#,
            ),
            ("/api/v1/sessions/loop-session", completed),
            (
                "/api/v1/sessions/loop-session/loop",
                r#"{"session_id":"loop-session","loop":{"id":"loop-1","state":"scheduled","last_run_id":"second","last_run_status":"running"}}"#,
            ),
            (
                "/api/v1/sessions/loop-session",
                r#"{"session":{"id":"loop-session","is_running":true}}"#,
            ),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            assert!(request.starts_with(&format!("GET {path} ")), "{request}");
            respond_test_http(&mut socket, "application/json", contents).await;
        }
        let (mut sse, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut sse).await;
        assert!(
            request.starts_with("GET /api/v1/events/loop-session "),
            "{request}"
        );
        sse.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: keep-alive\r\n\r\n",
        )
        .await
        .unwrap();
        sse.flush().await.unwrap();
        let mut pending_reads = 0;
        for _ in 0..4 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            let contents = if request.starts_with("GET /api/v1/respond/loop-session/pending ") {
                pending_reads += 1;
                if pending_reads == 1 {
                    respond_test_http(
                        &mut socket,
                        "application/json",
                        r#"{"has_pending_question":false}"#,
                    )
                    .await;
                    continue;
                }
                if pending_reads == 2 {
                    respond_test_http(&mut socket, "application/json", "{").await;
                    continue;
                }
                serde_json::json!({
                    "has_pending_question": true,
                    "question": "Allow scheduled tests?",
                    "tool_call_id": "loop-approval",
                    "interaction_kind": "permission",
                    "permission_request": sample_permission_request(
                        "loop-session", "loop-approval", vec![PermissionDecisionKind::AllowOnce],
                    ),
                })
            } else {
                assert!(
                    request.starts_with("GET /api/v1/subagents/snapshot "),
                    "{request}"
                );
                serde_json::json!({
                    "schema_version": 1, "snapshot_seq": 1, "approvals_revision": 0,
                    "approvals": [], "children": [],
                })
            };
            respond_test_http(&mut socket, "application/json", &contents.to_string()).await;
        }
        tokio::select! {
            connection = listener.accept() => panic!("Unexpected loop request: {connection:?}"),
            result = stop_rx => result.unwrap(),
        }
        sse.write_all(b"data: {\"type\":\"cancelled\",\"message\":\"Cancelled remotely\"}\n\ndata: [DONE]\n\n")
                .await.unwrap();
        sse.shutdown().await.unwrap();
        let cancelled = r#"{"session":{"id":"loop-session","last_run_status":"cancelled"}}"#;
        for (path, body) in [
            (
                "/api/v1/sessions/loop-session/loop",
                r#"{"session_id":"loop-session","loop":{"id":"loop-1","state":"stopped","last_run_id":"second","last_run_status":"cancelled"}}"#,
            ),
            ("/api/v1/sessions/loop-session", cancelled),
            (
                "/api/v1/history/loop-session",
                r#"{"session_id":"loop-session","messages":[{"id":"first-reply","role":"assistant","content":"First scheduled reply"},{"id":"second-reply","role":"assistant","content":"Second reply with its earlier prefix"}]}"#,
            ),
            ("/api/v1/sessions/loop-session", cancelled),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            assert!(request.starts_with(&format!("GET {path} ")), "{request}");
            respond_test_http(&mut socket, "application/json", body).await;
        }
    });

    for _ in 0..2 {
        app.poll_active_loop_watch();
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            &event,
            AppEvent::SessionLoopObserved { result: Ok(_), .. }
        ));
        app.handle_event(event).await.unwrap();
    }
    assert_eq!(app.chat.messages[0].content, "First scheduled reply");
    assert!(app.chat.streaming);
    let connection =
        tokio::time::timeout(Duration::from_secs(5), app.sse_rx.as_mut().unwrap().recv())
            .await
            .unwrap()
            .unwrap();
    app.handle_session_sse_event(connection).unwrap();
    for _ in 0..2 {
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        app.handle_event(event).await.unwrap();
    }
    assert!(app.pending_question.is_none());
    app.handle_sse_event(AgentEvent::ToolApprovalRequested {
        tool_call_id: "loop-approval".into(),
        tool_name: "exec_command".into(),
        parameters: serde_json::json!({}),
    })
    .unwrap();
    let failed = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(failed).await.unwrap();
    app.poll_active_loop_watch();
    let retry = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(retry).await.unwrap();
    let question = app
        .pending_question
        .as_ref()
        .expect("scheduled permission question");
    assert!(
        matches!(&question.kind, ActiveQuestionKind::Permission(request)
            if request.request.request_id == "loop-approval")
    );
    assert_eq!(app.chat.textarea.lines(), ["A newer draft"]);

    app.chat.pending_loop_composer = Some(ComposerSnapshot::capture(&app.chat));
    app.handle_event(acknowledgment(&app, "stopped"))
        .await
        .unwrap();
    assert!(app
        .chat
        .loop_watch
        .as_ref()
        .is_some_and(|watch| watch.draining));
    assert!(app.pending_question.is_some());
    assert!(app.sse_task.is_some());
    stop_tx.send(()).unwrap();
    let terminal =
        tokio::time::timeout(Duration::from_secs(5), app.sse_rx.as_mut().unwrap().recv())
            .await
            .unwrap()
            .unwrap();
    app.handle_session_sse_event(terminal).unwrap();
    assert!(!app.chat.streaming);
    app.poll_active_loop_watch();
    let history = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    app.handle_event(history).await.unwrap();
    assert!(app.chat.loop_watch.is_none());
    assert_eq!(app.chat.messages.len(), 2);
    assert_eq!(
        app.chat.messages[1].content,
        "Second reply with its earlier prefix"
    );
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    app.detach_stream();
}

#[tokio::test]
async fn acknowledged_loop_command_preserves_the_current_turn() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("current-session".to_string());
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("current-turn".to_string());
    app.chat.current_response = "response in progress".to_string();
    let reply = serde_json::json!({
        "session_id": "current-session",
        "stream_url": "/api/v1/events/current-session",
        "status": "accepted",
        "loop_command": {
            "action": "stop",
            "should_execute": false,
            "loop": {"state": "stopped", "last_run_status": "running"}
        }
    });
    for newer_draft in [None, Some("A newer draft")] {
        app.install_command_draft("/loop stop".to_string());
        app.chat.pending_loop_composer = Some(ComposerSnapshot::capture(&app.chat));
        if let Some(draft) = newer_draft {
            app.install_command_draft(draft.to_string());
        }
        app.handle_event(AppEvent::LoopChatFinished {
            context_id: app.chat.context_id,
            session_id: app.chat.session_id.clone(),
            message: "/loop stop".to_string(),
            result: Ok(serde_json::from_value(reply.clone()).unwrap()),
        })
        .await
        .unwrap();
        assert_eq!(app.chat.textarea.lines(), [newer_draft.unwrap_or_default()]);
    }

    assert!(app.chat.streaming);
    assert_eq!(app.chat.current_turn_id.as_deref(), Some("current-turn"));
    assert_eq!(app.chat.current_response, "response in progress");
    assert!(app.chat.messages.is_empty());
    assert!(app.sse_task.is_none());
    assert_eq!(app.status_message, "Loop stopped · last run running");
}

#[tokio::test]
async fn chat_start_failure_preserves_a_terminal_block_for_the_optimistic_turn() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("live:assistant:7".to_string());
    let context_id = app.chat.context_id;

    app.handle_event(AppEvent::ChatStarted {
        context_id,
        turn_id: "live:assistant:7".to_string(),
        result: Err("server unavailable".to_string()),
    })
    .await
    .unwrap();

    assert!(!app.chat.streaming);
    assert!(app.chat.current_turn_id.is_none());
    assert_eq!(app.chat.messages.len(), 1);
    assert_eq!(app.chat.messages[0].id, "live:assistant:7");
    assert_eq!(
        app.chat.messages[0].terminal_status.as_deref(),
        Some("failed to start: server unavailable")
    );
    assert!(app.status_message.contains("server unavailable"));
}

#[tokio::test]
async fn stale_chat_receipts_cannot_mutate_a_newer_turn() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("current-session".to_string());
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("new-turn".to_string());
    app.chat.current_response = "new partial".to_string();
    app.status_message = "Streaming new turn".to_string();
    let context_id = app.chat.context_id;

    app.handle_event(AppEvent::ChatStarted {
        context_id,
        turn_id: "old-turn".to_string(),
        result: Ok(test_chat_start("stale-session", "started")),
    })
    .await
    .unwrap();
    app.handle_event(AppEvent::ChatStarted {
        context_id,
        turn_id: "old-turn".to_string(),
        result: Err("old chat failed".into()),
    })
    .await
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("current-session"));
    assert_eq!(app.chat.current_turn_id.as_deref(), Some("new-turn"));
    assert_eq!(app.chat.current_response, "new partial");
    assert!(app.chat.streaming);
    assert_eq!(app.status_message, "Streaming new turn");
    assert!(app.notifications.is_empty());
}

#[tokio::test]
async fn stop_requested_before_chat_response_cancels_only_the_acknowledged_run() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut app = App::new(BambooClient::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    )));
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);
    let turn_id = app.begin_chat_turn("cancel even a new session".into(), 0);
    app.chat.awaiting_chat = true;

    app.stop_streaming();
    assert_eq!(
        app.chat.stop_requested_turn_id.as_deref(),
        Some(turn_id.as_str())
    );
    app.handle_event(AppEvent::ChatStarted {
        context_id: app.chat.context_id,
        turn_id,
        result: Ok(test_chat_start("new-session", "started")),
    })
    .await
    .unwrap();

    assert!(app.sse_task.is_none());
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let request = read_test_http_request(&mut socket).await;
    assert!(request.starts_with("POST /api/v1/stop/new-session "));
    assert!(request
        .to_ascii_lowercase()
        .contains("bamboo-run-id: specific-run"));
    respond_test_http(
        &mut socket,
        "application/json",
        r#"{"success":true,"session_id":"new-session","run_id":"specific-run"}"#,
    )
    .await;
    app.handle_event(event_rx.recv().await.unwrap())
        .await
        .unwrap();
    assert!(!app.chat.streaming);
}

/// `StopFinished { result: Err, .. }` must still finalize streaming locally so the
/// operator regains control of the input even when the stop request
/// itself failed (e.g. the server is unreachable) — `App::running` stays
/// `true` (the app itself does not exit).
#[tokio::test]
async fn stop_failure_still_finalizes_and_keeps_app_running() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.session_id = Some("s1".to_string());
    app.chat.current_turn_id = Some("turn-1".to_string());

    let stream_epoch = app.sse_epoch;
    app.handle_event(AppEvent::StopFinished {
        session_id: "s1".to_string(),
        turn_id: "turn-1".to_string(),
        stream_epoch,
        result: Err("server unreachable".to_string()),
    })
    .await
    .unwrap();

    assert!(
        !app.chat.streaming,
        "streaming must clear despite the error"
    );
    assert!(app.running, "a failed stop must not tear down the app");
    assert!(app.status_message.contains("server unreachable"));
}

/// `StopFinished { result: Ok, .. }` finalizes streaming and reports "Stopped".
#[tokio::test]
async fn stop_success_finalizes_with_stopped_status() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.session_id = Some("s1".to_string());
    app.chat.current_turn_id = Some("turn-1".to_string());

    let stream_epoch = app.sse_epoch;
    app.handle_event(AppEvent::StopFinished {
        session_id: "s1".to_string(),
        turn_id: "turn-1".to_string(),
        stream_epoch,
        result: Ok(()),
    })
    .await
    .unwrap();

    assert!(!app.chat.streaming);
    assert_eq!(app.status_message, "Stopped");
}

#[tokio::test]
async fn stale_stop_response_cannot_finalize_a_newer_turn() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.session_id = Some("s1".to_string());
    app.chat.current_turn_id = Some("live:assistant:stop".to_string());

    app.handle_sse_event(AgentEvent::Cancelled {
        message: Some("cancelled by operator".to_string()),
    })
    .unwrap();
    assert_eq!(app.chat.messages.len(), 1);

    // The operator starts another turn after the terminal SSE but before
    // the old HTTP stop response arrives.
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("live:assistant:new".to_string());
    app.chat.current_response = "new turn output".to_string();
    app.status_message = "Streaming new turn".to_string();

    app.handle_event(AppEvent::StopFinished {
        session_id: "s1".to_string(),
        turn_id: "live:assistant:stop".to_string(),
        stream_epoch: app.sse_epoch,
        result: Ok(()),
    })
    .await
    .unwrap();

    assert_eq!(
        app.chat.messages.len(),
        1,
        "the HTTP response must not create a second terminal-only turn"
    );
    assert!(app.chat.streaming, "the newer turn must remain active");
    assert_eq!(
        app.chat.current_turn_id.as_deref(),
        Some("live:assistant:new")
    );
    assert_eq!(app.chat.current_response, "new turn output");
    assert_eq!(
        app.chat.messages[0].terminal_status.as_deref(),
        Some("cancelled by operator")
    );
    assert_eq!(app.status_message, "Streaming new turn");
}

// ── Session resume (WP3) ──

fn opened(messages: Vec<ChatMessage>) -> OpenedSession {
    OpenedSession {
        parent_session_id: None,
        messages,
        model: "claude-sonnet-5".to_string(),
        provider: None,
        reasoning_effort: None,
        project_id: None,
        permission_mode: SessionPermissionMode::Default,
        bypass_permissions: false,
        is_running: false,
        running_child_count: 0,
        last_run_status: None,
        pending: None,
        truncated: false,
        total_message_count: 0,
    }
}

#[tokio::test]
async fn resumed_browser_eval_pending_status_uses_projected_question() {
    let code = "document.querySelector('#private-code').value";
    let url = "https://example.com/account?token=private-query";
    for tool_name in ["browser_eval", "default::browser_eval"] {
        let session_id = "permission-session";
        let request_id = "eval-call";
        let mut request = sample_permission_request(
            session_id,
            request_id,
            vec![PermissionDecisionKind::AllowOnce],
        );
        request.tool_name = tool_name.to_string();
        request.permission_type = PermissionType::BrowserInteraction;
        request.resource = "browser_eval:17:private-fingerprint".to_string();
        let pending = PendingQuestion {
            has_pending_question: true,
            question: format!("Approve {code} on {url}?"),
            tool_call_id: Some(request_id.to_string()),
            tool_name: Some(tool_name.to_string()),
            interaction_kind: Some(PendingInteractionKind::Permission),
            permission_request: Some(request),
            tool_arguments: Some(serde_json::json!({"code":code,"expected_url":url})),
            ..PendingQuestion::default()
        };
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.opening_session_id = Some(session_id.to_string());
        app.handle_event(AppEvent::SessionOpened {
            session_id: session_id.to_string(),
            epoch: 0,
            result: Ok(OpenedSession {
                parent_session_id: None,
                pending: Some(pending),
                ..opened(Vec::new())
            }),
        })
        .await
        .unwrap();
        assert_eq!(
            app.status_message,
            "Question: Allow browser page JavaScript? (answer in the dialog)"
        );
        let question = app.pending_question.as_ref().expect("pending modal");
        assert_eq!(question.question, "Allow browser page JavaScript?");
        for private in [code, url, "private-query"] {
            assert!(!app.status_message.contains(private));
        }
    }
}

fn asst_msg(content: &str) -> ChatMessage {
    ChatMessage {
        id: format!("test:{content}"),
        role: MessageRole::Assistant,
        content: content.to_string(),
        tool_calls: Vec::new(),
        reasoning: None,
        sub_agents: Vec::new(),
        image_count: 0,
        terminal_status: None,
    }
}

#[tokio::test]
async fn focused_reply_opens_fence_picker_and_copies_the_selected_exact_body() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let code = "first line\r\n";
    let diagram = "\tA[中文 🧭] --> B\r\n".repeat(70);
    let reply = format!(
            "Instructions\r\n```rust options\r\n{code}```\r\n~~~mermaid\r\n{diagram}~~~\r\n```\r\nunfinished",
        );
    app.chat.messages.push(ChatMessage {
        id: "fenced-reply".into(),
        ..asst_msg(&reply)
    });
    let focused = "fenced-reply:assistant".to_string();
    app.chat.focused_block = Some(focused.clone());

    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert_eq!(
        app.active_action_contexts()[0],
        ActionContext::FenceCopyPicker
    );
    let picker = app.fence_copy_picker.as_ref().unwrap();
    assert_eq!(picker.entries.len(), 2);
    assert_eq!(picker.entries[0].language.as_deref(), Some("rust"));
    assert_eq!(picker.entries[0].source, code);
    assert_eq!(picker.entries[1].language.as_deref(), Some("mermaid"));
    assert_eq!(picker.selected, 0);
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    assert_eq!(app.fence_copy_picker.as_ref().unwrap().selected, 1);

    let mut copied = Vec::new();
    app.handle_fence_copy_picker_key(key(KeyCode::Char('y')), |value| {
        copied.extend_from_slice(value.as_bytes());
        Ok(())
    });
    assert_eq!(copied, diagram.as_bytes());
    assert_eq!(app.status_message, "Copied code fence");
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.fence_copy_picker.is_none());
    assert_eq!(app.chat.focused_block.as_ref(), Some(&focused));
    assert_eq!(app.conversation_blocks()[0].copy_text(), reply);
}

#[tokio::test]
async fn fence_source_view_routes_scrolling_and_returns_to_the_same_selection() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let mut source = format!("\t界e\u{301}👩‍💻{} far end\r\n", "x".repeat(96));
    for line in 2..=90 {
        source.push_str(&format!("source line {line}\r\n"));
    }
    let reply = format!("```rust\r\n{source}```\r\n~~~text\nsecond fence\n~~~");
    app.chat.messages.push(ChatMessage {
        id: "source-reply".into(),
        ..asst_msg(&reply)
    });
    app.chat.focused_block = Some("source-reply:assistant".into());

    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let preview = app
        .fence_copy_picker
        .as_ref()
        .unwrap()
        .preview
        .as_ref()
        .unwrap();
    assert_eq!(preview.line_count, 90);
    preview.set_viewport(5, 24);

    app.handle_key(key(KeyCode::PageDown)).await.unwrap();
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_mouse(crossterm::event::MouseEvent {
        kind: crossterm::event::MouseEventKind::ScrollDown,
        column: 1,
        row: 1,
        modifiers: crossterm::event::KeyModifiers::NONE,
    });
    for key_code in [KeyCode::Right, KeyCode::Right, KeyCode::Left] {
        app.handle_key(key(key_code)).await.unwrap();
    }
    let picker = app.fence_copy_picker.as_ref().unwrap();
    assert_eq!(picker.selected, 0);
    let preview = picker.preview.as_ref().unwrap();
    assert_eq!((preview.first_line(), preview.first_column()), (9, 4));

    let mut copied = String::new();
    app.handle_fence_copy_picker_key(key(KeyCode::Char('y')), |value| {
        copied.push_str(value);
        Ok(())
    });
    assert_eq!(copied, source);
    let preview = app
        .fence_copy_picker
        .as_ref()
        .unwrap()
        .preview
        .as_ref()
        .unwrap();
    preview.set_viewport(90, 200);
    preview.set_viewport(5, 24);
    assert_eq!((preview.first_line(), preview.first_column()), (0, 0));

    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    let picker = app.fence_copy_picker.as_ref().unwrap();
    assert_eq!(picker.selected, 0);
    assert!(picker.preview.is_none());
    app.handle_key(key(KeyCode::Down)).await.unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    let picker = app.fence_copy_picker.as_ref().unwrap();
    assert_eq!(picker.selected, 1);
    let preview = picker.preview.as_ref().unwrap();
    assert_eq!(preview.line_count, 1);
    assert_eq!((preview.first_line(), preview.first_column()), (0, 0));
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert_eq!(app.fence_copy_picker.as_ref().unwrap().selected, 1);
    app.handle_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.fence_copy_picker.is_none());
    assert_eq!(
        app.chat.focused_block.as_deref(),
        Some("source-reply:assistant")
    );
}

#[test]
fn fence_source_pan_reaches_the_suffix_of_contextually_measured_text() {
    let source = format!("{}SUFFIX", "لا".repeat(56));
    let preview = FenceSourcePreview::new(&source);
    preview.set_viewport(10, 56);
    preview.move_by(0, isize::MAX);

    assert_eq!(preview.first_column(), 62);
    let final_window = crate::text::slice_cells(&source, preview.first_column(), 56);
    assert!(final_window.ends_with("SUFFIX"));
}

#[tokio::test]
async fn fence_picker_rejects_replaced_source_and_closes_on_session_switch() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages.push(ChatMessage {
        id: "reply".into(),
        ..asst_msg("```rust\nfirst\n```")
    });
    app.chat.focused_block = Some("reply:assistant".into());
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app
        .fence_copy_picker
        .as_ref()
        .is_some_and(|picker| picker.preview.is_some()));

    app.chat.messages[0].content = "```rust\nother\n```".into();
    app.handle_fence_copy_picker_key(key(KeyCode::Char('y')), |_| {
        panic!("a replaced reply must never reach the clipboard")
    });
    assert!(app.fence_copy_picker.is_none());

    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.fence_copy_picker.is_some());
    app.new_session();
    assert!(app.fence_copy_picker.is_none());
    assert!(app.chat.focused_block.is_none());
}

#[tokio::test]
async fn loop_history_for_another_context_preserves_the_fence_picker() {
    let watch = || LoopWatch {
        id: "loop".into(),
        token: "watch-token".into(),
        pending: true,
        displayed_run: None,
        attached_run: None,
        draining: false,
        question_recovery: LoopQuestionRecovery::None,
    };
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("visible".into());
    app.chat.loop_watch = Some(watch());
    app.chat.messages.push(ChatMessage {
        id: "reply".into(),
        ..asst_msg("```rust\nlet value = 1;\n```")
    });
    app.chat.focused_block = Some("reply:assistant".into());
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.fence_copy_picker.is_some());

    let background_context = app.allocate_context_id();
    let mut background = SessionUiContext::blank(background_context);
    background.chat.session_id = Some("background".into());
    background.chat.loop_watch = Some(watch());
    app.cache_context(background);

    for (context_id, session_id, keeps_picker) in [
        (background_context, "background", true),
        (app.chat.context_id, "visible", false),
    ] {
        app.handle_event(AppEvent::SessionLoopObserved {
            context_id,
            session_id: session_id.into(),
            watch_token: "watch-token".into(),
            stream_epoch: 0,
            result: Ok(LoopObservation::History {
                run_id: "latest".into(),
                history: HistoryResponse::default(),
                last_run_status: Some("completed".into()),
                draining: false,
            }),
        })
        .await
        .unwrap();
        assert_eq!(app.chat.session_id.as_deref(), Some("visible"));
        assert_eq!(app.fence_copy_picker.is_some(), keeps_picker);
    }
    assert!(app.chat.messages.is_empty());
}

#[tokio::test]
async fn streaming_reply_does_not_open_the_fence_picker() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("active".into());
    app.chat.current_response = "```rust\nlet value = 1;\n```".into();
    app.chat.focused_block = Some("active:assistant".into());
    assert!(app.conversation_blocks().iter().any(|block| {
        block.id == "active:assistant"
            && matches!(
                block.kind,
                ConversationBlockKind::AssistantMarkdown {
                    streaming: true,
                    ..
                }
            )
    }));
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.fence_copy_picker.is_none());
}

#[test]
fn replayed_running_tool_and_child_update_history_without_duplicate_live_rows() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages.push(ChatMessage {
        id: "history:active".to_string(),
        role: MessageRole::Assistant,
        content: String::new(),
        tool_calls: vec![ToolCallDisplay {
            id: "tool-active".to_string(),
            tool_name: "Read".to_string(),
            arguments: "{}".to_string(),
            result: None,
            stream_output: String::new(),
            error: None,
            phase: "pending".to_string(),
        }],
        reasoning: None,
        sub_agents: vec![SubAgentDisplay {
            child_session_id: "child-active".to_string(),
            title: Some("worker".to_string()),
            status: "running".to_string(),
            error: None,
        }],
        image_count: 0,
        terminal_status: None,
    });
    app.chat.prepare_replay_reconciliation();
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("session:s1:active".to_string());

    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "tool-active".to_string(),
        tool_name: "Read".to_string(),
        arguments: serde_json::json!({ "path": "a" }),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolToken {
        tool_call_id: "tool-active".to_string(),
        content: "partial".to_string(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "tool-active".to_string(),
        result: ToolResult {
            success: true,
            result: "complete result".to_string(),
        },
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "child-active".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();

    assert!(app.chat.current_tool_calls.is_empty());
    assert!(app.chat.sub_agents.is_empty());
    let history = &app.chat.messages[0];
    assert_eq!(history.tool_calls.len(), 1);
    assert_eq!(history.tool_calls[0].tool_name, "Read");
    assert_eq!(history.tool_calls[0].phase, "complete");
    assert_eq!(
        history.tool_calls[0].result.as_deref(),
        Some("complete result")
    );
    assert_eq!(history.tool_calls[0].stream_output, "partial");
    assert_eq!(history.sub_agents.len(), 1);
    assert_eq!(history.sub_agents[0].status, "completed");
}

#[test]
fn replay_tool_reconciliation_is_scoped_to_the_latest_user_turn() {
    let pending_tool = |id: &str| ToolCallDisplay {
        id: id.to_string(),
        tool_name: "Read".to_string(),
        arguments: "{}".to_string(),
        result: None,
        stream_output: String::new(),
        error: None,
        phase: "pending".to_string(),
    };
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.messages = vec![
        ChatMessage {
            id: "history:older-assistant".to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            tool_calls: vec![pending_tool("provider-reused-id")],
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:latest-user".to_string(),
            role: MessageRole::User,
            content: "new turn".to_string(),
            tool_calls: Vec::new(),
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
        ChatMessage {
            id: "history:active-assistant".to_string(),
            role: MessageRole::Assistant,
            content: String::new(),
            tool_calls: vec![pending_tool("active-id")],
            reasoning: None,
            sub_agents: Vec::new(),
            image_count: 0,
            terminal_status: None,
        },
    ];

    app.chat.prepare_replay_reconciliation();

    assert!(!app.chat.replay_tool_ids.contains("provider-reused-id"));
    assert!(app.chat.replay_tool_ids.contains("active-id"));
    assert_eq!(app.chat.replay_tool_ids.len(), 1);
}

/// A successful resume installs the mapped history, the model, and the
/// session id; switches to the Chat tab; and leaves `streaming` false
/// when the session isn't currently running.
#[tokio::test]
async fn session_opened_installs_state_and_switches_tab() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Sessions;
    // Leftover scratch state from a previous session — must be wiped.
    app.chat.current_response = "stale partial".to_string();
    app.chat.token_usage = Some(TokenUsage {
        prompt_tokens: 1,
        completion_tokens: 1,
        total_tokens: 2,
    });

    app.opening_session_id = Some("s1".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "s1".to_string(),
        epoch: 0,
        result: Ok(opened(vec![asst_msg("hello again")])),
    })
    .await
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("s1"));
    assert_eq!(app.chat.model, "claude-sonnet-5");
    assert_eq!(app.chat.messages.len(), 1);
    assert_eq!(app.tab, Tab::Chat);
    assert!(app.chat.auto_scroll);
    assert!(
        !app.chat.streaming,
        "is_running: false must not start streaming"
    );
    assert!(app.chat.current_response.is_empty(), "scratch state wiped");
    assert!(app.chat.token_usage.is_none(), "scratch state wiped");
}

/// The session picker closes before its asynchronous resume finishes. A
/// plain Enter during that gap must keep the composer draft intact instead
/// of starting a chat against the previously visible session.
#[tokio::test]
async fn chat_enter_during_session_resume_preserves_draft_and_does_not_send() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-a".to_string());
    app.opening_session_id = Some("session-b".to_string());
    for character in "send after resume".chars() {
        app.chat.textarea.input(key(KeyCode::Char(character)));
    }

    app.handle_chat_key(key(KeyCode::Enter)).await.unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("session-a"));
    assert_eq!(app.opening_session_id.as_deref(), Some("session-b"));
    assert_eq!(app.chat.textarea.lines().join("\n"), "send after resume");
    assert!(app.chat.messages.is_empty());
    assert!(!app.chat.streaming);
    assert_eq!(
        app.status_message,
        "Session is still resuming — message kept as draft"
    );
}

#[tokio::test]
async fn out_of_order_session_open_result_is_ignored() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("current".to_string());
    app.opening_session_id = Some("newest".to_string());

    app.handle_event(AppEvent::SessionOpened {
        session_id: "older".to_string(),
        epoch: 0,
        result: Ok(opened(vec![asst_msg("stale")])),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("current"));
    assert_eq!(app.opening_session_id.as_deref(), Some("newest"));

    app.handle_event(AppEvent::SessionOpened {
        session_id: "newest".to_string(),
        epoch: 0,
        result: Ok(opened(vec![asst_msg("fresh")])),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("newest"));
    assert_eq!(app.chat.messages[0].content, "fresh");
    assert!(app.opening_session_id.is_none());
}

#[tokio::test]
async fn older_success_for_the_same_session_cannot_satisfy_a_newer_open() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("current".to_string());
    app.opening_session_id = Some("target".to_string());
    app.opening_session_epoch = 2;

    app.handle_event(AppEvent::SessionOpened {
        session_id: "target".to_string(),
        epoch: 1,
        result: Ok(opened(vec![asst_msg("stale")])),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("current"));
    assert_eq!(app.opening_session_id.as_deref(), Some("target"));
    assert_eq!(app.opening_session_epoch, 2);

    app.handle_event(AppEvent::SessionOpened {
        session_id: "target".to_string(),
        epoch: 2,
        result: Ok(opened(vec![asst_msg("fresh")])),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("target"));
    assert_eq!(app.chat.messages[0].content, "fresh");
    assert!(app.opening_session_id.is_none());
}

#[tokio::test]
async fn older_failure_for_the_same_session_cannot_cancel_a_newer_open() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("current".to_string());
    app.opening_session_id = Some("target".to_string());
    app.opening_session_epoch = 2;

    app.handle_event(AppEvent::SessionOpened {
        session_id: "target".to_string(),
        epoch: 1,
        result: Err("stale failure".to_string()),
    })
    .await
    .unwrap();
    assert_eq!(app.opening_session_id.as_deref(), Some("target"));
    assert!(app.notifications.is_empty());

    app.handle_event(AppEvent::SessionOpened {
        session_id: "target".to_string(),
        epoch: 2,
        result: Ok(opened(vec![asst_msg("fresh")])),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("target"));
    assert_eq!(app.chat.messages[0].content, "fresh");
    assert!(app.opening_session_id.is_none());
}

#[tokio::test]
async fn repeated_resume_aborts_the_previous_network_task() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let (accepted_tx, mut accepted_rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        let mut sockets = Vec::new();
        for index in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(
                read_test_http_path(&mut socket).await,
                "/api/v1/sessions/target"
            );
            sockets.push(socket);
            accepted_tx.send(index).unwrap();
        }
        std::future::pending::<()>().await;
    });

    let mut app = App::new(BambooClient::new(&base_url));
    let (event_tx, _event_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);
    app.resume_session("target".to_string());
    tokio::time::timeout(std::time::Duration::from_secs(5), accepted_rx.recv())
        .await
        .expect("first request should connect")
        .expect("server signal should remain open");
    let first = app
        .opening_session_task
        .as_ref()
        .expect("first resume task tracked")
        .abort_handle();
    let first_epoch = app.opening_session_epoch;

    app.resume_session("target".to_string());
    tokio::time::timeout(std::time::Duration::from_secs(5), accepted_rx.recv())
        .await
        .expect("replacement request should connect")
        .expect("server signal should remain open");
    tokio::task::yield_now().await;

    assert!(
        first.is_finished(),
        "superseded resume task must be aborted"
    );
    assert!(app.opening_session_task.is_some());
    assert!(app.opening_session_epoch > first_epoch);
    assert_eq!(app.opening_session_id.as_deref(), Some("target"));
    server.abort();
}

#[tokio::test]
async fn opening_another_session_keeps_the_previous_stream_in_background() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("old".to_string());
    let (sse_tx, sse_rx) = mpsc::channel::<SessionSseEvent>(SESSION_SSE_CHANNEL_CAPACITY);
    let old_tx = sse_tx.clone();
    app.sse_tx = Some(sse_tx);
    app.sse_rx = Some(sse_rx);
    app.sse_task = Some(tokio::spawn(std::future::pending()));
    app.opening_session_id = Some("new".to_string());

    app.handle_event(AppEvent::SessionOpened {
        session_id: "new".to_string(),
        epoch: 0,
        result: Ok(opened(vec![])),
    })
    .await
    .unwrap();

    assert!(app.sse_tx.is_none(), "new stopped session has no stream");
    assert!(app.sse_rx.is_none(), "new stopped session has no receiver");
    assert!(app.sse_task.is_none(), "new stopped session has no task");
    let parked = app.session_views.get("old").expect("old session parked");
    assert!(parked.sse_task.is_some());
    assert!(parked.sse_rx.is_some());
    assert!(
        !old_tx.is_closed(),
        "the old SSE sender remains observed in the background"
    );
}

#[test]
fn stale_session_sse_event_cannot_mutate_the_current_session() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("new".to_string());
    let clarification = || AgentEvent::NeedClarification {
        question: "Old session question".to_string(),
        options: Some(vec!["Wrong".to_string()]),
        tool_call_id: Some("old-tool".to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        allow_custom: false,
        source: Some("pause_tool".to_string()),
    };

    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "old".to_string(),
        stream_epoch: app.sse_epoch,
        event: Box::new(clarification()),
    })
    .unwrap();
    assert!(app.pending_question.is_none());

    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "new".to_string(),
        stream_epoch: app.sse_epoch,
        event: Box::new(clarification()),
    })
    .unwrap();
    assert!(app.pending_question.is_some());
}

#[tokio::test]
async fn transport_failure_preserves_question_draft_and_answer_reattaches_stream() {
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    app.chat.streaming = true;
    app.connected = true;
    app.handle_question_key(key(KeyCode::Char('c')))
        .await
        .unwrap();
    for ch in "keep this draft".chars() {
        app.handle_question_key(key(KeyCode::Char(ch)))
            .await
            .unwrap();
    }
    let identity = question_identity(&app);
    let epoch = app.answer_epoch;
    let (sse_tx, sse_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
    app.sse_tx = Some(sse_tx);
    app.sse_rx = Some(sse_rx);
    app.sse_task = Some(tokio::spawn(std::future::pending()));

    app.handle_session_sse_event(SessionSseEvent::TransportFailed {
        session_id: "sess-1".to_string(),
        stream_epoch: app.sse_epoch,
        message: "retry budget exhausted".to_string(),
    })
    .unwrap();

    let question = app.pending_question.as_ref().expect("question retained");
    assert_eq!(question.custom.as_deref(), Some("keep this draft"));
    assert_eq!(app.answer_epoch, epoch);
    assert!(
        app.chat.streaming,
        "unknown server run stays input-blocking"
    );
    assert!(app.stream_disconnected);
    assert!(!app.connected);
    assert!(app.sse_task.is_none());

    app.handle_event(AppEvent::AnswerSubmitted {
        epoch,
        identity,
        answer: "keep this draft".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "started".to_string(),
        }),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_none());
    assert!(app.chat.streaming);
    assert!(app.sse_task.is_some(), "successful answer reattaches SSE");
    let resumed_turn_id = app
        .chat
        .current_turn_id
        .clone()
        .expect("answer allocates a stable resumed-turn id");
    app.handle_sse_event(AgentEvent::ExecutionStarted {
        run_id: "server-run-9".to_string(),
        session_id: "sess-1".to_string(),
        started_at: "2026-08-10T00:00:00Z".to_string(),
    })
    .unwrap();
    assert_eq!(
        app.chat.current_turn_id.as_deref(),
        Some(resumed_turn_id.as_str())
    );
    app.detach_stream();
}

#[tokio::test]
async fn transport_failure_keeps_unknown_active_run_input_blocked_and_partial_output() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-transport".to_string());
    app.chat.streaming = true;
    app.chat.current_response = "partial 你好".to_string();
    app.chat.textarea.input(key(KeyCode::Char('n')));
    app.chat.textarea.input(key(KeyCode::Char('e')));
    app.chat.textarea.input(key(KeyCode::Char('w')));
    let (sse_tx, sse_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
    app.sse_tx = Some(sse_tx);
    app.sse_rx = Some(sse_rx);
    app.sse_task = Some(tokio::spawn(std::future::pending()));

    app.handle_session_sse_event(SessionSseEvent::TransportFailed {
        session_id: "sess-transport".to_string(),
        stream_epoch: app.sse_epoch,
        message: "network gone".to_string(),
    })
    .unwrap();
    app.handle_chat_key(key(KeyCode::Enter)).await.unwrap();

    assert!(app.chat.streaming);
    assert!(app.stream_disconnected);
    assert_eq!(app.chat.current_response, "partial 你好");
    assert_eq!(app.chat.textarea.lines(), &["new"]);
    assert!(app.chat.messages.is_empty());
}

#[tokio::test]
async fn stale_transport_failure_cannot_detach_a_new_stream_generation() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-1".to_string());
    app.sse_epoch = 8;
    app.sse_task = Some(tokio::spawn(std::future::pending()));

    app.handle_session_sse_event(SessionSseEvent::TransportFailed {
        session_id: "sess-1".to_string(),
        stream_epoch: 7,
        message: "old stream failed".to_string(),
    })
    .unwrap();

    assert!(app.sse_task.is_some());
    assert_eq!(app.sse_epoch, 8);
    app.detach_stream();
}

#[tokio::test]
async fn clarification_boundary_complete_preserves_modal_and_draft() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-1".to_string());
    app.chat.streaming = true;
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "call-1".to_string(),
        tool_name: "ConclusionWithOptions".to_string(),
        arguments: serde_json::json!({ "question": "Choose carefully" }),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "Choose carefully".to_string(),
        options: Some(vec!["A".to_string()]),
        tool_call_id: Some("call-1".to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        allow_custom: true,
        source: Some("pause_tool".to_string()),
    })
    .unwrap();
    app.pending_question.as_mut().unwrap().custom = Some("草稿🙂".to_string());
    let epoch = app.answer_epoch;

    app.handle_sse_event(AgentEvent::Complete {
        usage: TokenUsage {
            prompt_tokens: 1,
            completion_tokens: 1,
            total_tokens: 2,
        },
    })
    .unwrap();

    let question = app.pending_question.as_ref().expect("modal remains");
    assert_eq!(question.tool_call_id.as_deref(), Some("call-1"));
    assert_eq!(question.custom.as_deref(), Some("草稿🙂"));
    assert_eq!(app.answer_epoch, epoch);
    assert!(app.chat.streaming);
    let terminal_rows = app
        .conversation_blocks()
        .into_iter()
        .filter_map(|block| match block.kind {
            ConversationBlockKind::TerminalStatus(status) => Some(status),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        terminal_rows,
        vec!["paused — waiting for answer"],
        "a clarification pause must not also claim that the run is running"
    );

    // The pause flushed the still-running question tool into history. A
    // resumed terminal event must reconcile that exact row, not create an
    // `unknown` duplicate in live scratch state.
    app.handle_sse_event(AgentEvent::ExecutionStarted {
        run_id: "resume-1".to_string(),
        session_id: "sess-1".to_string(),
        started_at: "now".to_string(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "call-1".to_string(),
        result: ToolResult {
            success: true,
            result: "A".to_string(),
        },
    })
    .unwrap();
    assert!(app.chat.current_tool_calls.is_empty());
    let question_tools = app
        .chat
        .messages
        .iter()
        .flat_map(|message| &message.tool_calls)
        .filter(|tool| tool.id == "call-1")
        .collect::<Vec<_>>();
    assert_eq!(question_tools.len(), 1);
    assert_eq!(question_tools[0].phase, "complete");
    assert_eq!(question_tools[0].result.as_deref(), Some("A"));
    app.detach_stream();
}

#[test]
fn successor_complete_without_replayed_started_is_terminal_while_answer_submits() {
    let mut app = app_with_question(vec!["A"]);
    app.pending_question.as_mut().unwrap().submitting = true;
    app.handle_sse_event(AgentEvent::Token {
        content: "恢复完成🙂".to_string(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::Complete {
        usage: TokenUsage {
            prompt_tokens: 1,
            completion_tokens: 1,
            total_tokens: 2,
        },
    })
    .unwrap();

    assert!(app.pending_question.is_none());
    assert!(!app.chat.streaming);
    assert_eq!(app.chat.messages.last().unwrap().content, "恢复完成🙂");
}

#[tokio::test]
async fn non_resuming_answer_status_is_not_overwritten_by_ready() {
    let mut app = app_with_question(vec!["A"]);
    let identity = question_identity(&app);
    let epoch = app.answer_epoch;
    app.handle_event(AppEvent::AnswerSubmitted {
        epoch,
        identity,
        answer: "A".to_string(),
        result: Ok(AnswerSubmissionOutcome::Clarification {
            auto_resume_status: "error: session not found".to_string(),
        }),
    })
    .await
    .unwrap();

    assert_eq!(app.status_message, "Answered: A (error: session not found)");
}

#[tokio::test]
async fn single_chat_recovers_a_completed_turn_when_subscription_misses_the_text() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut app = App::new(BambooClient::new(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    )));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.chat.model = "shared".to_owned();
    app.chat.provider = Some("provider-b".to_owned());
    app.chat.reasoning_effort = Some(ReasoningEffort::Xhigh);
    app.chat.textarea.insert_str("quick reply");
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = read_test_http_request(&mut socket).await;
        assert!(request.starts_with("POST /api/v1/chat "));
        let (_, body) = request.split_once("\r\n\r\n").unwrap();
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(
            body["execution"],
            serde_json::json!({"model":"shared","provider":"provider-b","reasoning_effort":"xhigh"})
        );
        respond_test_http(&mut socket, "application/json", r#"{"session_id":"fast","status":"started","stream_url":"/events","run_id":"run-1","message_id":"input-1"}"#).await;
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            assert!(request.starts_with("GET "));
            let path = request.split_whitespace().nth(1).unwrap();
            if path == "/api/v1/events/fast" {
                respond_test_http(&mut socket, "text/event-stream", "data: {\"type\":\"complete\",\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n").await;
            } else if path == "/api/v1/history/fast?since_message_id=input-1&require_cursor=true" {
                respond_test_http(&mut socket, "application/json", r#"{"session_id":"fast","is_delta":true,"messages":[{"id":"final","role":"assistant","content":"完整回复"},{"id":"other","role":"user","content":"later"},{"id":"next","role":"assistant","content":"other reply"}]}"#).await;
                break;
            } else {
                respond_test_http(
                    &mut socket,
                    "application/json",
                    r#"{"has_pending_question":false}"#,
                )
                .await;
            }
        }
    });
    app.handle_key(key(KeyCode::Enter)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            app.poll_sse();
            if let Ok(event) = rx.try_recv() {
                app.handle_event(event).await.unwrap();
            }
            if app.chat.messages.iter().any(|m| m.content == "完整回复") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(!app.chat.streaming);
    assert_eq!(app.chat.messages.len(), 2);
    assert_eq!(app.chat.messages[1].id, "final");
    assert_eq!(
        app.chat.messages[1].terminal_status.as_deref(),
        Some("completed")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn answer_replaces_live_old_stream_before_fast_successor_events() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let (successor_sent_tx, successor_sent_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut successor_sse, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut successor_sse).await,
            "/api/v1/events/sess-1"
        );
        successor_sse
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: keep-alive\r\n\r\n",
                )
                .await
                .unwrap();
        successor_sse.flush().await.unwrap();

        let (mut respond_socket, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut respond_socket).await,
            "/api/v1/respond/sess-1"
        );

        // The successor completes before the respond HTTP body is
        // returned. Only a subscriber installed before POST can observe
        // this complete sequence.
        successor_sse
                .write_all(
                    concat!(
                        "data: {\"type\":\"execution_started\",\"run_id\":\"run-successor\",\"session_id\":\"sess-1\",\"started_at\":\"2026-08-10T00:00:00Z\"}\n\n",
                        "data: {\"type\":\"token\",\"content\":\"快速恢复🙂\"}\n\n",
                        "data: {\"type\":\"complete\",\"run_id\":\"run-successor\",\"session_id\":\"sess-1\",\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        successor_sse.flush().await.unwrap();
        successor_sent_tx.send(()).ok();
        respond_test_http(
            &mut respond_socket,
            "application/json",
            r#"{"auto_resume_status":"started"}"#,
        )
        .await;
    });

    let mut app = app_with_question(vec!["A"]);
    app.client = BambooClient::new(&base_url);
    let (app_tx, _app_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(app_tx);

    // Model the dangerous old state: readiness is still true and the task
    // is still live, but its pause Complete is already queued for the UI.
    let old_epoch = app.sse_epoch;
    let (old_tx, old_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
    old_tx
        .send(SessionSseEvent::Event {
            session_id: "sess-1".to_string(),
            stream_epoch: old_epoch,
            event: Box::new(AgentEvent::Complete {
                usage: TokenUsage {
                    prompt_tokens: 1,
                    completion_tokens: 1,
                    total_tokens: 2,
                },
            }),
        })
        .await
        .unwrap();
    app.sse_tx = Some(old_tx);
    app.sse_rx = Some(old_rx);
    app.sse_task = Some(tokio::spawn(std::future::pending()));
    let (_old_ready_tx, old_ready_rx) = tokio::sync::watch::channel(true);
    app.sse_ready = Some(old_ready_rx);

    app.submit_question(QuestionSubmission::Clarification("A".to_string()));
    assert_ne!(
        app.sse_epoch, old_epoch,
        "answer must replace old generation"
    );
    successor_sent_rx.await.unwrap();

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while app
        .chat
        .messages
        .last()
        .is_none_or(|message| message.content != "快速恢复🙂")
    {
        assert!(tokio::time::Instant::now() < deadline);
        app.poll_sse();
        tokio::task::yield_now().await;
    }

    assert!(app.pending_question.is_none());
    assert!(!app.chat.streaming);
    assert_eq!(app.chat.messages.last().unwrap().content, "快速恢复🙂");
    server.await.unwrap();
    app.detach_stream();
}

#[tokio::test]
async fn reconnect_recovers_a_clarification_created_during_the_sse_gap() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let fake_server = tokio::spawn(async move {
        let mut event_connections = 0;
        let mut pending_requests = 0;
        let mut snapshot_requests = 0;
        while event_connections < 2 || pending_requests < 2 || snapshot_requests < 2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let path = read_test_http_path(&mut stream).await;
            if path == "/api/v1/events/sess-gap" {
                event_connections += 1;
                if event_connections == 1 {
                    // Drop the first stream. The authoritative question is
                    // created during this gap and is deliberately absent
                    // from critical-event replay.
                    respond_test_http(&mut stream, "text/event-stream", "").await;
                } else {
                    respond_test_http(
                            &mut stream,
                            "text/event-stream",
                            "data: {\"type\":\"complete\",\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n",
                        )
                        .await;
                }
            } else if path == "/api/v1/respond/sess-gap/pending" {
                pending_requests += 1;
                if pending_requests == 1 {
                    respond_test_http(
                        &mut stream,
                        "application/json",
                        r#"{"has_pending_question":false}"#,
                    )
                    .await;
                } else {
                    respond_test_http(
                            &mut stream,
                            "application/json",
                            r#"{"has_pending_question":true,"question":"Recovered gap question","options":["Approve"],"allow_custom":false,"tool_call_id":"gap-tool","tool_name":"request_permissions","source":"pause_tool"}"#,
                        )
                        .await;
                }
            } else if path == "/api/v1/subagents/snapshot" {
                snapshot_requests += 1;
                respond_test_http(
                        &mut stream,
                        "application/json",
                        &format!(
                            r#"{{"schema_version":1,"snapshot_seq":{snapshot_requests},"approvals_revision":0,"approvals":[],"children":[]}}"#
                        ),
                    )
                    .await;
            } else {
                panic!("unexpected fake-server path: {path}");
            }
        }
    });

    let mut app = App::new(BambooClient::new(&base_url));
    app.chat.session_id = Some("sess-gap".to_string());
    let (app_tx, mut app_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(app_tx);
    let (sse_tx, mut sse_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
    let (sse_task, _ready) = SseStream::start(&base_url, "sess-gap", 0, sse_tx).unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let message = sse_rx.recv().await.expect("SSE control event");
            let reconnected = matches!(
                &message,
                SessionSseEvent::Connected {
                    reconnecting: true,
                    ..
                }
            );
            app.handle_session_sse_event(message).unwrap();
            if reconnected {
                break;
            }
        }
    })
    .await
    .expect("SSE should reconnect after the deliberate gap");

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while app.pending_question.is_none() {
            let reconciled = app_rx
                .recv()
                .await
                .expect("app event channel should stay open");
            assert!(matches!(
                &reconciled,
                AppEvent::PendingQuestionReconciled { session_id, .. }
                    | AppEvent::ChildApprovalSnapshotLoaded { session_id, .. }
                    if session_id == "sess-gap"
            ));
            app.handle_event(reconciled).await.unwrap();
        }
    })
    .await
    .expect("reconnect reconciliation should recover the question");

    let question = app
        .pending_question
        .as_ref()
        .expect("reconnect should recover the missed clarification");
    assert_eq!(question.question, "Recovered gap question");
    assert_eq!(question.tool_call_id.as_deref(), Some("gap-tool"));

    tokio::time::timeout(std::time::Duration::from_secs(5), fake_server)
        .await
        .expect("fake server should serve every request")
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), sse_task)
        .await
        .expect("terminal replay should stop the SSE task")
        .unwrap();
}

#[tokio::test]
async fn older_reconciliation_response_cannot_supersede_newer_request() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-race".to_string());
    app.pending_reconcile_epoch = 2;
    let answer_epoch = app.answer_epoch;

    // Request 1 finishes after request 2 has already been issued. It must
    // be discarded before it can bump answer_epoch and thereby invalidate
    // request 2's authoritative response.
    app.handle_event(AppEvent::PendingQuestionReconciled {
        session_id: "sess-race".to_string(),
        epoch: answer_epoch,
        reconcile_epoch: 1,
        result: Ok(PendingQuestion {
            has_pending_question: true,
            question: "Stale question A".to_string(),
            options: Some(vec!["A".to_string()]),
            allow_custom: false,
            tool_call_id: Some("tool-a".to_string()),
            tool_name: Some("ConclusionWithOptions".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Clarification),
            ..PendingQuestion::default()
        }),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_none());
    assert_eq!(app.answer_epoch, answer_epoch);

    app.handle_event(AppEvent::PendingQuestionReconciled {
        session_id: "sess-race".to_string(),
        epoch: answer_epoch,
        reconcile_epoch: 2,
        result: Ok(PendingQuestion {
            has_pending_question: true,
            question: "Current question B".to_string(),
            options: Some(vec!["B".to_string()]),
            allow_custom: false,
            tool_call_id: Some("tool-b".to_string()),
            tool_name: Some("ConclusionWithOptions".to_string()),
            source: Some("pause_tool".to_string()),
            interaction_kind: Some(PendingInteractionKind::Clarification),
            ..PendingQuestion::default()
        }),
    })
    .await
    .unwrap();

    let question = app.pending_question.as_ref().expect("newest result wins");
    assert_eq!(question.question, "Current question B");
    assert_eq!(question.tool_call_id.as_deref(), Some("tool-b"));
}

#[tokio::test]
async fn initial_sse_handshake_recovers_a_question_created_before_subscription() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let fake_server = tokio::spawn(async move {
        let mut events_served = false;
        let mut pending_served = false;
        let mut snapshot_served = false;
        while !events_served || !pending_served || !snapshot_served {
            let (mut stream, _) = listener.accept().await.unwrap();
            match read_test_http_path(&mut stream).await.as_str() {
                "/api/v1/events/sess-initial-gap" => {
                    events_served = true;
                    // No NeedClarification replay: the question existed
                    // before this first subscription was established.
                    respond_test_http(
                            &mut stream,
                            "text/event-stream",
                            "data: {\"type\":\"complete\",\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n",
                        )
                        .await;
                }
                "/api/v1/respond/sess-initial-gap/pending" => {
                    pending_served = true;
                    respond_test_http(
                            &mut stream,
                            "application/json",
                            r#"{"has_pending_question":true,"question":"Initial gap question","options":["Continue"],"allow_custom":false,"tool_call_id":"initial-gap-tool","tool_name":"request_permissions","source":"pause_tool"}"#,
                        )
                        .await;
                }
                "/api/v1/subagents/snapshot" => {
                    snapshot_served = true;
                    respond_test_http(
                            &mut stream,
                            "application/json",
                            r#"{"schema_version":1,"snapshot_seq":1,"approvals_revision":0,"approvals":[],"children":[]}"#,
                        )
                        .await;
                }
                path => panic!("unexpected fake-server path: {path}"),
            }
        }
    });

    let mut app = App::new(BambooClient::new(&base_url));
    app.chat.session_id = Some("sess-initial-gap".to_string());
    let (app_tx, mut app_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(app_tx);
    let (sse_tx, mut sse_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
    let (sse_task, _ready) = SseStream::start(&base_url, "sess-initial-gap", 0, sse_tx).unwrap();

    let connected = tokio::time::timeout(std::time::Duration::from_secs(5), sse_rx.recv())
        .await
        .expect("initial SSE handshake should finish")
        .expect("SSE control channel should stay open");
    assert!(matches!(
        &connected,
        SessionSseEvent::Connected {
            reconnecting: false,
            ..
        }
    ));
    app.handle_session_sse_event(connected).unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while app.pending_question.is_none() {
            let reconciled = app_rx
                .recv()
                .await
                .expect("app event channel should stay open");
            assert!(matches!(
                &reconciled,
                AppEvent::PendingQuestionReconciled { session_id, .. }
                    | AppEvent::ChildApprovalSnapshotLoaded { session_id, .. }
                    if session_id == "sess-initial-gap"
            ));
            app.handle_event(reconciled).await.unwrap();
        }
    })
    .await
    .expect("initial pending reconciliation should finish");
    let question = app
        .pending_question
        .as_ref()
        .expect("initial handshake must recover the pre-subscription question");
    assert_eq!(question.question, "Initial gap question");
    assert_eq!(question.tool_call_id.as_deref(), Some("initial-gap-tool"));

    tokio::time::timeout(std::time::Duration::from_secs(5), fake_server)
        .await
        .expect("fake server should serve initial sync")
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), sse_task)
        .await
        .expect("terminal frame should stop the SSE task")
        .unwrap();
}

/// `is_running: true` reattaches the SSE stream and sets `streaming`.
/// `event_tx` isn't wired in a bare `App::new`, so `attach_stream`'s
/// `SseStream::start` call still runs (it only spawns a task, no network
/// yet) — this asserts the flag flip, not a real connection.
#[tokio::test]
async fn session_opened_reattaches_when_running() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));

    app.opening_session_id = Some("s1".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "s1".to_string(),
        epoch: 0,
        result: Ok(OpenedSession {
            parent_session_id: None,
            is_running: true,
            ..opened(vec![])
        }),
    })
    .await
    .unwrap();

    assert!(app.chat.streaming, "is_running: true must reattach");
    assert_eq!(app.status_message, "Reattached — streaming");
}

#[tokio::test]
async fn session_opened_reattaches_for_running_children_without_locking_composer() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.opening_session_id = Some("parent".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "parent".to_string(),
        epoch: 0,
        result: Ok(OpenedSession {
            parent_session_id: None,
            running_child_count: 1,
            last_run_status: Some("completed".to_string()),
            ..opened(vec![])
        }),
    })
    .await
    .unwrap();

    assert!(app.chat.parent_terminal_pending);
    assert!(
        !app.chat.streaming,
        "a terminal parent must leave the composer usable"
    );
    assert!(app.active_needs_history_refresh);
    assert_eq!(app.status_message, "Reattached — child agents running");
    assert!(app.sse_task.is_some(), "child-only work must reattach SSE");
    assert_eq!(
        app.session_activity("parent").unwrap().status,
        SessionActivityStatus::Disconnected,
        "the strip stays explicit about reconnecting until Connected arrives"
    );
}

/// A truncated resume surfaces "showing last N of M" as an Info
/// notification.
#[tokio::test]
async fn session_opened_truncated_notifies() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));

    app.opening_session_id = Some("s1".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "s1".to_string(),
        epoch: 0,
        result: Ok(OpenedSession {
            parent_session_id: None,
            truncated: true,
            total_message_count: 5000,
            ..opened(vec![asst_msg("a"), asst_msg("b")])
        }),
    })
    .await
    .unwrap();

    let last = app.notifications.last().expect("truncation notified");
    assert!(last.text.contains("Showing last 2 of 5000 messages"));
}

/// A resumed session with a pending question opens the modal, matching
/// the SSE `NeedClarification` free-text-when-no-options rule.
#[tokio::test]
async fn session_opened_with_pending_question_opens_modal() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));

    app.opening_session_id = Some("s1".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "s1".to_string(),
        epoch: 0,
        result: Ok(OpenedSession {
            parent_session_id: None,
            pending: Some(PendingQuestion {
                has_pending_question: true,
                question: "Proceed?".to_string(),
                options: None,
                allow_custom: true,
                interaction_kind: Some(PendingInteractionKind::Clarification),
                ..Default::default()
            }),
            ..opened(vec![])
        }),
    })
    .await
    .unwrap();

    let q = app.pending_question.as_ref().expect("modal opened");
    assert_eq!(q.question, "Proceed?");
    assert!(q.options.is_empty());
    assert!(q.custom.is_some(), "no options ⇒ free-text entry");
}

/// A failed resume surfaces an error and touches nothing else.
#[tokio::test]
async fn session_opened_failure_notifies_and_leaves_chat_untouched() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("old".to_string());
    app.chat.textarea.input(key(KeyCode::Char('d')));
    let (event_tx, _event_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);

    app.opening_session_id = Some("s1".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "s1".to_string(),
        epoch: 0,
        result: Err("not found".to_string()),
    })
    .await
    .unwrap();

    assert_eq!(
        app.chat.session_id.as_deref(),
        Some("old"),
        "a failed resume must not clobber the current session"
    );
    assert!(
        app.opening_session_id.is_none(),
        "the failed resume must release the send gate"
    );
    let last = app.notifications.last().expect("failure notified");
    assert!(last.text.contains("not found"));
    assert_eq!(last.level, NoticeLevel::Error);
    assert!(app.status_message.contains("Failed to open session"));

    app.handle_chat_key(key(KeyCode::Enter)).await.unwrap();
    assert!(app.chat.streaming, "the retained draft can now be sent");
    assert_eq!(app.chat.messages.last().unwrap().content, "d");
    assert!(app.chat.textarea.lines().join("\n").is_empty());
}

#[tokio::test]
async fn pending_question_detail_failure_aborts_session_open() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let summary_body = r#"{"session":{"id":"s1","model":"model","is_running":false,"has_pending_question":true,"message_count":0}}"#;
        let (mut summary_before, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut summary_before).await,
            "/api/v1/sessions/s1"
        );
        respond_test_http(&mut summary_before, "application/json", summary_body).await;

        let (mut history, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut history).await,
            "/api/v1/history/s1"
        );
        respond_test_http(
            &mut history,
            "application/json",
            r#"{"session_id":"s1","messages":[],"truncated":false,"total_message_count":0}"#,
        )
        .await;

        let (mut summary_after, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut summary_after).await,
            "/api/v1/sessions/s1"
        );
        respond_test_http(&mut summary_after, "application/json", summary_body).await;

        let (mut pending, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut pending).await,
            "/api/v1/respond/s1/pending"
        );
        let body = r#"{"error":"storage unavailable"}"#;
        let response = format!(
                "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        pending.write_all(response.as_bytes()).await.unwrap();
        pending.shutdown().await.unwrap();
    });

    let mut app = App::new(BambooClient::new(&base_url));
    app.chat.session_id = Some("old".to_string());
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.resume_session("s1".to_string());

    let event = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("resume result should arrive")
        .expect("event channel should stay open");
    assert!(matches!(
        &event,
        AppEvent::SessionOpened {
            session_id,
            result: Err(error),
            ..
        } if session_id == "s1" && error.contains("pending question")
    ));
    app.handle_event(event).await.unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("old"));
    assert!(app.pending_question.is_none());
    assert!(app
        .notifications
        .last()
        .is_some_and(|notice| notice.text.contains("pending question")));
    server.await.unwrap();
}

#[tokio::test]
async fn resume_retries_when_completion_lands_between_history_and_summary() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let running = r#"{"session":{"id":"s1","model":"model","is_running":true,"has_pending_question":false,"message_count":1}}"#;
        let completed = r#"{"session":{"id":"s1","model":"model","is_running":false,"has_pending_question":false,"last_run_status":"completed","message_count":2}}"#;
        let early_history = r#"{"session_id":"s1","messages":[{"id":"u1","role":"user","content":"prompt"}],"truncated":false,"total_message_count":1}"#;
        let final_history = r#"{"session_id":"s1","messages":[{"id":"u1","role":"user","content":"prompt"},{"id":"a1","role":"assistant","content":"final answer"}],"truncated":false,"total_message_count":2}"#;
        for (path, body) in [
            ("/api/v1/sessions/s1", running),
            ("/api/v1/history/s1", early_history),
            ("/api/v1/sessions/s1", completed),
            ("/api/v1/sessions/s1", completed),
            ("/api/v1/history/s1", final_history),
            ("/api/v1/sessions/s1", completed),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(read_test_http_path(&mut socket).await, path);
            respond_test_http(&mut socket, "application/json", body).await;
        }
    });

    let mut app = App::new(BambooClient::new(&base_url));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.resume_session("s1".to_string());
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("resume should finish")
        .expect("event channel should remain open");
    let AppEvent::SessionOpened {
        result: Ok(opened), ..
    } = &event
    else {
        panic!("expected successful session open");
    };
    assert_eq!(
        opened
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>(),
        vec!["prompt", "final answer"]
    );
    app.handle_event(event).await.unwrap();
    assert_eq!(app.chat.messages.len(), 2);
    assert_eq!(app.chat.messages[1].content, "final answer");
    assert!(!app.active_needs_history_refresh);
    server.await.unwrap();
}

#[tokio::test]
async fn resume_retries_when_summary_timestamp_changes_without_count_change() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let before = r#"{"session":{"id":"s1","model":"model","is_running":false,"has_pending_question":false,"last_run_status":"completed","message_count":1,"updated_at":"2026-08-15T01:00:00Z"}}"#;
        let after = r#"{"session":{"id":"s1","model":"model","is_running":false,"has_pending_question":false,"last_run_status":"completed","message_count":1,"updated_at":"2026-08-15T01:00:01Z"}}"#;
        let stale_history = r#"{"session_id":"s1","messages":[{"id":"a1","role":"assistant","content":"stale tool state"}],"truncated":false,"total_message_count":1}"#;
        let fresh_history = r#"{"session_id":"s1","messages":[{"id":"a1","role":"assistant","content":"fresh tool state"}],"truncated":false,"total_message_count":1}"#;
        for (path, body) in [
            ("/api/v1/sessions/s1", before),
            ("/api/v1/history/s1", stale_history),
            ("/api/v1/sessions/s1", after),
            ("/api/v1/sessions/s1", after),
            ("/api/v1/history/s1", fresh_history),
            ("/api/v1/sessions/s1", after),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(read_test_http_path(&mut socket).await, path);
            respond_test_http(&mut socket, "application/json", body).await;
        }
    });

    let mut app = App::new(BambooClient::new(&base_url));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.resume_session("s1".to_string());
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("resume should finish")
        .expect("event channel should remain open");
    let AppEvent::SessionOpened {
        result: Ok(opened), ..
    } = event
    else {
        panic!("expected successful session open");
    };
    assert_eq!(opened.messages.len(), 1);
    assert_eq!(opened.messages[0].content, "fresh tool state");
    server.await.unwrap();
}

#[tokio::test]
async fn resume_retries_when_running_child_count_changes_during_history_fetch() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let child_running = r#"{"session":{"id":"parent","model":"model","is_running":false,"has_pending_question":false,"last_run_status":"completed","running_child_count":1,"message_count":1,"updated_at":"2026-08-15T01:00:00Z"}}"#;
        let child_done = r#"{"session":{"id":"parent","model":"model","is_running":false,"has_pending_question":false,"last_run_status":"completed","running_child_count":0,"message_count":1,"updated_at":"2026-08-15T01:00:00Z"}}"#;
        let early_history = r#"{"session_id":"parent","messages":[{"id":"a1","role":"assistant","content":"child running"}],"truncated":false,"total_message_count":1}"#;
        let final_history = r#"{"session_id":"parent","messages":[{"id":"a1","role":"assistant","content":"child finished"}],"truncated":false,"total_message_count":1}"#;
        for (path, body) in [
            ("/api/v1/sessions/parent", child_running),
            ("/api/v1/history/parent", early_history),
            ("/api/v1/sessions/parent", child_done),
            ("/api/v1/sessions/parent", child_done),
            ("/api/v1/history/parent", final_history),
            ("/api/v1/sessions/parent", child_done),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(read_test_http_path(&mut socket).await, path);
            respond_test_http(&mut socket, "application/json", body).await;
        }
    });

    let mut app = App::new(BambooClient::new(&base_url));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.resume_session("parent".to_string());
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("resume should finish")
        .expect("event channel should remain open");
    let AppEvent::SessionOpened {
        result: Ok(opened), ..
    } = event
    else {
        panic!("expected successful session open");
    };
    assert_eq!(opened.running_child_count, 0);
    assert_eq!(opened.messages[0].content, "child finished");
    server.await.unwrap();
}

#[tokio::test]
async fn resume_accepts_stable_summary_when_history_hides_internal_messages() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let summary = r#"{"session":{"id":"s1","model":"model","is_running":false,"has_pending_question":false,"last_run_status":"completed","message_count":2}}"#;
        let visible_history = r#"{"session_id":"s1","messages":[{"id":"a1","role":"assistant","content":"visible answer"}],"truncated":false,"total_message_count":1}"#;
        for (path, body) in [
            ("/api/v1/sessions/s1", summary),
            ("/api/v1/history/s1", visible_history),
            ("/api/v1/sessions/s1", summary),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(read_test_http_path(&mut socket).await, path);
            respond_test_http(&mut socket, "application/json", body).await;
        }
    });

    let mut app = App::new(BambooClient::new(&base_url));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.resume_session("s1".to_string());

    let event = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("resume should finish without retrying visible history")
        .expect("event channel should remain open");
    let AppEvent::SessionOpened {
        result: Ok(opened), ..
    } = event
    else {
        panic!("expected successful session open");
    };
    assert_eq!(opened.total_message_count, 1);
    assert_eq!(opened.messages.len(), 1);
    assert_eq!(opened.messages[0].content, "visible answer");
    server.await.unwrap();
}

#[tokio::test]
async fn chat_sends_launch_workspace_only_when_creating_a_session() {
    const WORKSPACE: &str = "/terminal/launch directory";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        for (session_id, workspace_path, project_id) in [
            (None, Some(WORKSPACE), None),
            (Some("first-session"), None, None),
            (Some("other-session"), None, None),
            (None, Some(WORKSPACE), None),
            (None, None, Some("other-project")),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            assert!(request.starts_with("POST /api/v1/chat "));
            let (_, body) = request.split_once("\r\n\r\n").unwrap();
            let payload: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(
                payload.get("session_id"),
                session_id.map(serde_json::Value::from).as_ref()
            );
            assert_eq!(
                payload.get("workspace_path"),
                workspace_path.map(serde_json::Value::from).as_ref()
            );
            assert_eq!(
                payload.get("project_id"),
                project_id.map(serde_json::Value::from).as_ref()
            );
            let reply = serde_json::json!({
                "session_id": session_id.unwrap_or("first-session"),
                "stream_url": "/events",
                "status": "accepted"
            });
            respond_test_http(&mut socket, "application/json", &reply.to_string()).await;
        }
    });

    let mut app = App::new(client);
    app.launch_workspace = Some(WORKSPACE.to_string());
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    for (index, session_id) in [
        None,
        Some("first-session"),
        Some("other-session"),
        None,
        None,
    ]
    .into_iter()
    .enumerate()
    {
        if index >= 3 {
            if index == 4 {
                app.chat.project_id = Some("other-project".to_string());
            }
            app.new_session();
        } else {
            app.chat.session_id = session_id.map(str::to_string);
        }
        app.chat.textarea.insert_str("test workspace selection");
        app.handle_key(key(KeyCode::Enter)).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap();
        let Some(AppEvent::ChatStarted {
            result: Ok(_),
            turn_id,
            ..
        }) = event
        else {
            panic!("chat should be accepted");
        };
        if index == 3 {
            app.chat.textarea.insert_str(" edited");
        }
        app.finish_chat_submission(&turn_id, true);
        if index == 3 {
            assert_eq!(
                app.chat.textarea.lines(),
                ["test workspace selection edited"]
            );
        } else {
            assert_eq!(app.chat.textarea.lines(), [""]);
        }
        app.chat.streaming = false;
    }
    server.await.unwrap();
}

#[tokio::test]
async fn launch_workspace_never_retries_into_a_reported_project() {
    use tokio::io::AsyncWriteExt;
    for body in [
        r#"{"error":{"code":"project_workspace_conflict"},"owner_project_id":"registered-project","session_project_id":"unassigned"}"#,
        r#"{"error":{"code":"project_workspace_conflict"},"candidate_project_ids":["registered-project","second"],"session_project_id":"unassigned"}"#,
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            assert!(request.starts_with("POST /api/v1/chat "));
            let (_, payload) = request.split_once("\r\n\r\n").unwrap();
            let chat: serde_json::Value = serde_json::from_str(payload).unwrap();
            assert_eq!(
                chat["message"],
                "hello from the worktree\n/tmp/test/report.txt"
            );
            assert_eq!(chat["workspace_path"], "/worktrees/registered/subdirectory");
            assert!(chat["project_id"].is_null());
            let response = format!(
                    "HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                );
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        });

        let mut app = App::new(client);
        app.launch_workspace = Some("/worktrees/registered/subdirectory".to_string());
        let (tx, mut rx) = mpsc::unbounded_channel();
        app.event_tx = Some(tx);
        app.insert_composer_text("/tmp/test/report.txt");
        app.chat.textarea.insert_str("hello from the worktree");
        let original = ComposerSnapshot::capture(&app.chat);
        app.handle_key(key(KeyCode::Enter)).await.unwrap();
        let started = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .expect("chat start event");
        assert!(
            matches!(&started, AppEvent::ChatStarted { result: Err(message), .. }
                if message.contains("registered-project") && message.contains("second") == body.contains("second"))
        );
        app.handle_event(started).await.unwrap();
        assert!(original.still_matches(&app.chat));
        assert!(app.chat.session_id.is_none());
        assert!(app.chat.project_id.is_none());
        server.await.unwrap();
    }
}

fn screenshot_contents() -> ClipboardContents {
    let png = BASE64_STANDARD.decode(clipboard::TEST_PNG).unwrap();
    ClipboardContents {
        image: Some(Arc::new(ClipboardImage::new(png, 2, 3))),
        text: None,
    }
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn ctrl_v_and_forwarded_cmd_v_attach_in_the_composer() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    for modifier in [KeyModifiers::CONTROL, KeyModifiers::SUPER] {
        app.next_clipboard_contents = Some(screenshot_contents());
        app.handle_event(AppEvent::Key(KeyEvent::new(KeyCode::Char('v'), modifier)))
            .await
            .unwrap();
        assert!(app.chat.reading_clipboard);
        let event = rx
            .try_recv()
            .expect("clipboard completion from the routed key");
        app.handle_event(event).await.unwrap();
        assert!(!app.chat.reading_clipboard);
    }
    assert_eq!(app.chat.composer_attachments.len(), 2);
    assert!(app.chat.messages.is_empty());
    app.help_visible = true;
    app.next_clipboard_contents = Some(screenshot_contents());
    app.handle_event(AppEvent::Key(KeyEvent::new(
        KeyCode::Char('v'),
        KeyModifiers::SUPER,
    )))
    .await
    .unwrap();
    assert!(app.next_clipboard_contents.is_some());
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn image_only_chat_sends_pixels_and_rejection_keeps_the_draft() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = BambooClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        for accept in [false, true] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_test_http_request(&mut socket).await;
            assert!(request.starts_with("POST /api/v1/chat "));
            let (_, body) = request.split_once("\r\n\r\n").unwrap();
            let payload: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(payload["message"], "");
            assert_eq!(
                payload["images"],
                serde_json::json!([{
                    "base64": format!("data:image/png;base64,{}", clipboard::TEST_PNG),
                    "name": "screenshot.png",
                    "type": "image/png",
                    "size": BASE64_STANDARD.decode(clipboard::TEST_PNG).unwrap().len()
                }])
            );
            if accept {
                respond_test_http(
                    &mut socket,
                    "application/json",
                    r#"{"session_id":"image-session","stream_url":"/events","status":"accepted"}"#,
                )
                .await;
            } else {
                socket.write_all(b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                socket.shutdown().await.unwrap();
            }
        }
    });
    let mut app = App::new(client);
    let (tx, mut rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);
    app.finish_clipboard_paste(Ok(screenshot_contents()));
    assert!(app.chat.has_composer_draft());
    for accepted in [false, true] {
        app.handle_key(key(KeyCode::Enter)).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .expect("chat completion");
        assert!(
            matches!(&result, AppEvent::ChatStarted { result, .. } if result.is_ok() == accepted)
        );
        assert!(app.chat.has_composer_draft());
        app.handle_event(result).await.unwrap();
        assert_eq!(app.chat.has_composer_draft(), !accepted);
    }
    assert_eq!(
        app.chat
            .messages
            .iter()
            .filter(|msg| msg.image_count == 1)
            .count(),
        2
    );
    server.await.unwrap();
}

#[test]
fn screenshot_remove_button_removes_only_its_attachment() {
    use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
    use ratatui::{backend::TestBackend, layout::Rect};

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.insert_composer_text("/tmp/test/report.txt");
    app.finish_clipboard_paste(Ok(screenshot_contents()));
    app.chat.textarea.insert_str("Review");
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
    let button = app.chat.attachment_remove_buttons.borrow()[0].0;
    assert_eq!(
        terminal.backend().buffer()[(button.x, button.y)].symbol(),
        "×"
    );
    for kind in [
        MouseEventKind::Down(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        app.handle_mouse(MouseEvent {
            kind,
            column: button.x,
            row: button.y,
            modifiers: KeyModifiers::empty(),
        });
    }
    assert_eq!(app.chat.textarea.lines(), ["Review"]);
    assert!(
        matches!(&app.chat.composer_attachments[..], [ComposerAttachment::File(file)] if file.name == "report.txt")
    );
}

/// `Ctrl+N` clears every session-scoped field but keeps the model and
/// stable Project membership.
#[tokio::test]
async fn ctrl_n_clears_session_but_keeps_model() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("s1".to_string());
    app.chat.model = "claude-sonnet-5".to_string();
    app.chat.provider = Some("anthropic".to_string());
    app.chat.project_id = Some("project-tui".to_string());
    app.chat.messages = vec![asst_msg("leftover")];
    app.chat.current_response = "partial".to_string();
    app.chat.token_usage = Some(TokenUsage {
        prompt_tokens: 1,
        completion_tokens: 1,
        total_tokens: 2,
    });
    app.dismissed_question = Some(active_question(
        "s1",
        "q".to_string(),
        None,
        "tool-1",
        true,
        "",
    ));

    app.handle_key(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::CONTROL))
        .await
        .unwrap();

    assert!(app.chat.session_id.is_none());
    assert!(app.chat.messages.is_empty());
    assert!(app.chat.current_response.is_empty());
    assert!(app.chat.token_usage.is_none());
    assert!(app.pending_question.is_none());
    assert!(
        app.dismissed_question.is_none(),
        "a stale cached question from the old session must not survive"
    );
    assert_eq!(
        app.chat.model, "claude-sonnet-5",
        "model must survive a new session"
    );
    assert_eq!(app.chat.provider.as_deref(), Some("anthropic"));
    assert_eq!(
        app.chat.project_id.as_deref(),
        Some("project-tui"),
        "Project membership must survive a new root session"
    );
    assert_eq!(app.status_message, "New session");
}

/// `Ctrl+N` parks a running session without stopping it and opens an
/// isolated composer for the next session.
#[tokio::test]
async fn ctrl_n_parks_streaming_session_and_opens_fresh_context() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.history_loaded = true;
    app.chat.session_id = Some("s1".to_string());
    app.chat.textarea.input(key(KeyCode::Char('a')));
    app.chat.scroll_offset = 7;
    let old_context_id = app.chat.context_id;

    app.handle_key(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::CONTROL))
        .await
        .unwrap();

    assert!(app.chat.session_id.is_none());
    assert!(!app.chat.streaming);
    assert_ne!(app.chat.context_id, old_context_id);
    let parked = app.session_views.get("s1").expect("running view parked");
    assert!(parked.chat.streaming);
    assert_eq!(parked.chat.textarea.lines().join("\n"), "a");
    assert_eq!(parked.chat.scroll_offset, 7);
}

/// Esc dismisses the question modal but caches it; the resolved reopen
/// binding brings it straight back without a network round-trip.
#[tokio::test]
async fn dismiss_status_and_reopen_use_resolved_global_bindings() {
    let mut app = app_with_question(vec!["Approve", "Deny"]);
    app.set_keymap(
        Keymap::from_json(
            r#"{"bindings":[
                    {"context":"global","action":"reopen-pending-question","keys":["F7"]},
                    {"context":"global","action":"quit-or-stop","keys":["F8"]}
                ]}"#,
        )
        .unwrap(),
        None,
    );
    app.chat.session_id = Some("s1".to_string());

    app.handle_question_key(key(KeyCode::Esc)).await.unwrap();
    assert!(app.pending_question.is_none());
    assert!(app.dismissed_question.is_some());
    assert!(app.status_message.contains("F7 reopens"));
    assert!(app.status_message.contains("F8 stops the run"));
    assert!(!app.status_message.contains("Ctrl+Q"));
    assert!(!app.status_message.contains("Ctrl+C"));

    app.handle_key(KeyEvent::new(KeyCode::F(7), KeyModifiers::empty()))
        .await
        .unwrap();

    let q = app.pending_question.as_ref().expect("question restored");
    assert_eq!(q.question, "Run this command?");
    assert_eq!(q.options, vec!["Approve".to_string(), "Deny".to_string()]);
    assert!(app.dismissed_question.is_none(), "cache consumed on reopen");
}

/// With nothing cached and no active session, `Ctrl+Q` just notifies
/// instead of spawning a doomed fetch.
#[tokio::test]
async fn ctrl_q_with_nothing_cached_and_no_session_notifies() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.handle_key(KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.pending_question.is_none());
    let last = app.notifications.last().expect("notified");
    assert!(last.text.contains("No pending question"));
}

#[tokio::test]
async fn ctrl_c_after_server_question_recovery_stops_instead_of_quitting() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-1".to_string());
    app.handle_event(AppEvent::PendingQuestionChecked {
        session_id: "sess-1".to_string(),
        epoch: app.answer_epoch,
        result: Ok(PendingQuestion {
            has_pending_question: true,
            question: "Still there?".to_string(),
            options: Some(vec!["Yes".to_string()]),
            allow_custom: false,
            tool_call_id: Some("tool-1".to_string()),
            interaction_kind: Some(PendingInteractionKind::Clarification),
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    assert_eq!(
        app.pending_question.as_ref().map(|q| q.question.as_str()),
        Some("Still there?")
    );
    assert!(app.chat.streaming);
    assert!(app.sse_task.is_some());

    let (event_tx, _event_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);

    app.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL))
        .await
        .unwrap();

    assert!(app.running, "Ctrl+C must not quit while the run is paused");
    assert_eq!(app.status_message, "Stopping...");
}

#[tokio::test]
async fn pending_question_checked_notifies_when_absent() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-1".to_string());
    app.handle_event(AppEvent::PendingQuestionChecked {
        session_id: "sess-1".to_string(),
        epoch: app.answer_epoch,
        result: Ok(PendingQuestion {
            has_pending_question: false,
            ..Default::default()
        }),
    })
    .await
    .unwrap();
    assert!(app.pending_question.is_none());
    let last = app.notifications.last().expect("notified");
    assert!(last.text.contains("No pending question"));
}

/// Regression (mirrors `schedule_form_captures_keys_through_handle_key`):
/// on the Chat tab, idle, a digit must type into the message textarea —
/// not switch tabs — or something like "top 3 issues" silently jumps to
/// the Mcp tab on the '3'.
#[tokio::test]
async fn digit_on_chat_tab_types_into_textarea_not_tab_switch() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let k = |c| KeyEvent::new(c, KeyModifiers::empty());

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;
    app.handle_key(k(KeyCode::Char('3'))).await.unwrap();
    assert_eq!(
        app.tab,
        Tab::Chat,
        "digit must not switch tabs while composing on Chat"
    );
    assert_eq!(app.chat.textarea.lines().join("\n"), "3");
}

/// ...but on every other tab digits still switch tabs (unchanged).
#[tokio::test]
async fn digit_on_sessions_tab_still_switches_tab() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let k = |c| KeyEvent::new(c, KeyModifiers::empty());

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Sessions;
    app.handle_key(k(KeyCode::Char('3'))).await.unwrap();
    assert_eq!(
        app.tab,
        Tab::Mcp,
        "digit '3' switches to tab index 2 (Mcp) outside Chat"
    );
}

/// Alt+Enter inserts a newline into the compose textarea; it must not
/// send the message the way plain Enter does.
#[tokio::test]
async fn alt_enter_inserts_newline_without_sending() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;

    app.handle_key(KeyEvent::new(KeyCode::Char('h'), KeyModifiers::empty()))
        .await
        .unwrap();
    app.handle_key(KeyEvent::new(KeyCode::Char('i'), KeyModifiers::empty()))
        .await
        .unwrap();
    assert_eq!(app.chat.textarea.lines().len(), 1);

    app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::ALT))
        .await
        .unwrap();
    assert_eq!(
        app.chat.textarea.lines().len(),
        2,
        "Alt+Enter must grow the textarea by a line, not send"
    );
    assert_eq!(app.chat.textarea.lines()[0], "hi");
    assert!(!app.chat.streaming, "Alt+Enter must not send the message");
    assert!(app.chat.messages.is_empty());
}

/// `?` is reachable as help everywhere except Chat, where it must type
/// into the textarea instead (F1 is the Chat-safe way to reach help).
#[tokio::test]
async fn question_mark_opens_help_except_on_chat() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let k = || KeyEvent::new(KeyCode::Char('?'), KeyModifiers::empty());

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Sessions;
    app.handle_key(k()).await.unwrap();
    assert!(app.help_visible, "'?' opens help on non-Chat tabs");

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;
    app.handle_key(k()).await.unwrap();
    assert!(
        !app.help_visible,
        "'?' must type into the chat textarea, not open help"
    );
    assert_eq!(app.chat.textarea.lines().join("\n"), "?");
}

/// F1 opens help on every tab, including Chat, unlike `?`.
#[tokio::test]
async fn f1_opens_help_on_chat_tab() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;
    app.handle_key(KeyEvent::new(KeyCode::F(1), KeyModifiers::empty()))
        .await
        .unwrap();
    assert!(app.help_visible);
    assert!(
        app.chat.textarea.lines().join("\n").is_empty(),
        "F1 must not leak into the textarea"
    );
}

/// Mouse wheel on a list tab (Sessions here) moves the selection instead
/// of being a dead input, 3 rows per notch and clamped to the list.
#[test]
fn mouse_wheel_on_sessions_moves_selection() {
    use crossterm::event::{MouseEvent, MouseEventKind};
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Sessions;
    app.sessions.sessions = vec![
        bare_session("s1"),
        bare_session("s2"),
        bare_session("s3"),
        bare_session("s4"),
        bare_session("s5"),
    ];
    app.sessions.selected = 0;
    let ev = |k| MouseEvent {
        kind: k,
        column: 0,
        row: 0,
        modifiers: crossterm::event::KeyModifiers::empty(),
    };

    app.handle_mouse(ev(MouseEventKind::ScrollDown));
    assert_eq!(app.sessions.selected, 3, "3 rows per notch");
    app.handle_mouse(ev(MouseEventKind::ScrollDown));
    assert_eq!(app.sessions.selected, 4, "clamped to the last index");
    app.handle_mouse(ev(MouseEventKind::ScrollUp));
    assert_eq!(app.sessions.selected, 1);
}

// ── Contextual searchable pickers (#636) ──

fn contextual_session_picker(sessions: Vec<SessionSummary>) -> SessionPicker {
    SessionPicker {
        epoch: 7,
        visible: (0..sessions.len()).collect(),
        sessions,
        query: String::new(),
        selected: 0,
        selection_touched: false,
        loading: false,
        error: None,
        total: 0,
        page_limit: 2,
        next_offset: None,
        mode: SessionPickerMode::Browse,
        session_rows: SessionRows::default(),
    }
}

#[tokio::test]
async fn ctrl_p_opens_contextual_picker_and_escape_preserves_chat_draft() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.textarea.input(key(KeyCode::Char('d')));
    app.chat.textarea.input(key(KeyCode::Char('r')));
    app.chat.scroll_offset = 11;
    app.status_message = "Keep this exact status".to_string();
    app.tab = Tab::Sessions;
    app.handle_key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.session_picker.is_none(), "Ctrl+P is Chat-tab only");

    app.tab = Tab::Chat;
    app.handle_key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.session_picker.is_some());
    app.handle_session_picker_key(key(KeyCode::Esc))
        .await
        .unwrap();
    assert!(app.session_picker.is_none());
    assert_eq!(app.chat.textarea.lines().join("\n"), "dr");
    assert_eq!(app.chat.scroll_offset, 11);
    assert_eq!(
        app.status_message,
        "Open session — Switch to Chat before using this action"
    );
}

#[tokio::test]
async fn ctrl_p_opens_session_switcher_while_streaming() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;
    app.chat.streaming = true;
    app.handle_key(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.session_picker.is_some());
}

#[tokio::test]
async fn session_picker_filters_title_model_id_and_status() {
    let mut title_match = bare_session("alpha-12345678");
    title_match.title = "Release investigation".to_string();
    title_match.model = "claude-sonnet".to_string();
    let mut model_match = bare_session("beta-87654321");
    model_match.title = "Other".to_string();
    model_match.model = "gpt-5.6-sol".to_string();
    model_match.is_running = true;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![title_match, model_match]));
    for character in "gpt".chars() {
        app.handle_session_picker_key(key(KeyCode::Char(character)))
            .await
            .unwrap();
    }
    let picker = app.session_picker.as_ref().unwrap();
    assert_eq!(picker.visible.len(), 1);
    assert_eq!(picker.selected_session().unwrap().id, "beta-87654321");

    for _ in 0..3 {
        app.handle_session_picker_key(key(KeyCode::Backspace))
            .await
            .unwrap();
    }
    for character in "running".chars() {
        app.handle_session_picker_key(key(KeyCode::Char(character)))
            .await
            .unwrap();
    }
    assert_eq!(
        app.session_picker
            .as_ref()
            .unwrap()
            .selected_session()
            .unwrap()
            .id,
        "beta-87654321"
    );
}

#[tokio::test]
async fn session_picker_pages_append_deduplicate_and_drop_stale_epochs() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![]));
    app.handle_event(AppEvent::SessionPickerPageLoaded {
        epoch: 7,
        offset: 0,
        observation_epoch: 1,
        result: Ok(ListSessionsEnvelope {
            sessions: vec![bare_session("s1"), bare_session("s2")],
            total: 3,
            limit: 2,
            offset: 0,
            next_offset: Some(2),
        }),
    })
    .await
    .unwrap();
    app.handle_event(AppEvent::SessionPickerPageLoaded {
        epoch: 7,
        offset: 2,
        observation_epoch: 2,
        result: Ok(ListSessionsEnvelope {
            sessions: vec![bare_session("s2"), bare_session("s3")],
            total: 3,
            limit: 2,
            offset: 2,
            next_offset: None,
        }),
    })
    .await
    .unwrap();
    app.handle_event(AppEvent::SessionPickerPageLoaded {
        epoch: 6,
        offset: 0,
        observation_epoch: 3,
        result: Ok(ListSessionsEnvelope {
            sessions: vec![bare_session("stale")],
            total: 1,
            limit: 2,
            offset: 0,
            next_offset: None,
        }),
    })
    .await
    .unwrap();

    let picker = app.session_picker.as_ref().unwrap();
    assert_eq!(
        picker
            .sessions
            .iter()
            .map(|session| session.id.as_str())
            .collect::<Vec<_>>(),
        vec!["s1", "s2", "s3"]
    );
    assert_eq!(picker.total, 3);
}

#[tokio::test]
async fn session_picker_page_failure_stops_until_explicit_retry() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let mut picker = contextual_session_picker(vec![bare_session("s1")]);
    picker.query = "match".to_string();
    picker.next_offset = Some(1);
    picker.total = 2;
    app.session_picker = Some(picker);

    app.handle_event(AppEvent::SessionPickerPageLoaded {
        epoch: 7,
        offset: 1,
        observation_epoch: 1,
        result: Err("offline".to_string()),
    })
    .await
    .unwrap();

    let picker = app.session_picker.as_ref().unwrap();
    assert_eq!(picker.next_offset, Some(1), "retry offset stays available");
    assert!(picker.error.as_deref().unwrap().contains("offline"));
    assert!(
        app.session_picker_task.is_none(),
        "an error must not immediately spawn the same page again"
    );
}

#[tokio::test]
async fn active_session_becomes_selected_when_a_later_page_arrives() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("active".to_string());
    app.session_picker = Some(contextual_session_picker(vec![]));
    for (offset, sessions, next_offset) in [
        (0, vec![bare_session("s1")], Some(1)),
        (1, vec![bare_session("active")], None),
    ] {
        app.handle_event(AppEvent::SessionPickerPageLoaded {
            epoch: 7,
            offset,
            observation_epoch: offset as u64 + 1,
            result: Ok(ListSessionsEnvelope {
                sessions,
                total: 2,
                limit: 1,
                offset,
                next_offset,
            }),
        })
        .await
        .unwrap();
    }

    assert_eq!(
        app.session_picker
            .as_ref()
            .unwrap()
            .selected_session()
            .unwrap()
            .id,
        "active"
    );
}

#[tokio::test]
async fn lazy_page_preserves_operator_selection_after_navigation() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("active".to_string());
    let mut picker = contextual_session_picker(vec![bare_session("s1"), bare_session("chosen")]);
    picker.selected = 1;
    picker.selection_touched = true;
    app.session_picker = Some(picker);

    app.handle_event(AppEvent::SessionPickerPageLoaded {
        epoch: 7,
        offset: 2,
        observation_epoch: 1,
        result: Ok(ListSessionsEnvelope {
            sessions: vec![bare_session("active")],
            total: 3,
            limit: 2,
            offset: 2,
            next_offset: None,
        }),
    })
    .await
    .unwrap();

    assert_eq!(
        app.session_picker
            .as_ref()
            .unwrap()
            .selected_session()
            .unwrap()
            .id,
        "chosen"
    );
}

#[tokio::test]
async fn fresh_version_rebases_an_untouched_rename_draft() {
    let mut original = bare_session("s1");
    original.title = "A".to_string();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![original]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Rename {
        session_id: "s1".to_string(),
        draft: "A".to_string(),
        base_title: "A".to_string(),
        draft_dirty: false,
        metadata_version: None,
        loading_version: true,
        submitting: false,
        error: None,
    };
    let mut fresh = bare_session("s1");
    fresh.title = "B".to_string();

    app.handle_event(AppEvent::SessionPickerVersionLoaded {
        epoch: 7,
        session_id: "s1".to_string(),
        intent: SessionPickerIntent::Rename,
        result: Ok(crate::api::VersionedSession {
            summary: fresh,
            metadata_version: 2,
        }),
    })
    .await
    .unwrap();

    let SessionPickerMode::Rename {
        draft,
        base_title,
        metadata_version,
        error,
        ..
    } = &app.session_picker.as_ref().unwrap().mode
    else {
        panic!("rename mode closed unexpectedly");
    };
    assert_eq!(draft, "B");
    assert_eq!(base_title, "B");
    assert_eq!(*metadata_version, Some(2));
    assert!(error.is_none());
}

#[tokio::test]
async fn fresh_changed_title_does_not_authorize_a_dirty_stale_draft() {
    let mut original = bare_session("s1");
    original.title = "A".to_string();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![original]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Rename {
        session_id: "s1".to_string(),
        draft: "my edit".to_string(),
        base_title: "A".to_string(),
        draft_dirty: true,
        metadata_version: None,
        loading_version: true,
        submitting: false,
        error: None,
    };
    let mut fresh = bare_session("s1");
    fresh.title = "B".to_string();

    app.handle_event(AppEvent::SessionPickerVersionLoaded {
        epoch: 7,
        session_id: "s1".to_string(),
        intent: SessionPickerIntent::Rename,
        result: Ok(crate::api::VersionedSession {
            summary: fresh,
            metadata_version: 2,
        }),
    })
    .await
    .unwrap();

    let SessionPickerMode::Rename {
        draft,
        base_title,
        metadata_version,
        error,
        ..
    } = &app.session_picker.as_ref().unwrap().mode
    else {
        panic!("rename mode closed unexpectedly");
    };
    assert_eq!(draft, "my edit");
    assert_eq!(base_title, "B");
    assert!(metadata_version.is_none());
    assert!(error.as_deref().unwrap().contains("Title changed"));
}

#[tokio::test]
async fn rename_conflict_preserves_draft_and_exposes_retry() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![bare_session("s1")]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Rename {
        session_id: "s1".to_string(),
        draft: "keep my draft".to_string(),
        base_title: "old title".to_string(),
        draft_dirty: true,
        metadata_version: Some(1),
        loading_version: false,
        submitting: true,
        error: None,
    };
    app.handle_event(AppEvent::SessionPickerPatched {
        epoch: 7,
        session_id: "s1".to_string(),
        intent: SessionPickerIntent::Rename,
        result: Err(crate::api::SessionMutationFailure::test_conflict(2)),
    })
    .await
    .unwrap();

    let SessionPickerMode::Rename {
        draft,
        metadata_version,
        submitting,
        error,
        ..
    } = &app.session_picker.as_ref().unwrap().mode
    else {
        panic!("rename mode must remain open");
    };
    assert_eq!(draft, "keep my draft");
    assert!(metadata_version.is_none());
    assert!(!submitting);
    assert!(error.as_deref().unwrap().contains("Version conflict"));
}

#[tokio::test]
async fn successful_pin_updates_row_without_closing_picker() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![bare_session("s1")]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Pinning {
        session_id: "s1".to_string(),
        target: true,
        loading_version: false,
        submitting: true,
        error: None,
    };
    let mut updated = bare_session("s1");
    updated.pinned = true;
    app.handle_event(AppEvent::SessionPickerPatched {
        epoch: 7,
        session_id: "s1".to_string(),
        intent: SessionPickerIntent::Pin(true),
        result: Ok(crate::api::VersionedSession {
            summary: updated,
            metadata_version: 2,
        }),
    })
    .await
    .unwrap();
    let picker = app.session_picker.as_ref().unwrap();
    assert!(matches!(picker.mode, SessionPickerMode::Browse));
    assert!(picker.sessions[0].pinned);
}

#[tokio::test]
async fn stale_mutation_response_cannot_satisfy_a_reopened_editor() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![bare_session("s1")]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Rename {
        session_id: "s1".to_string(),
        draft: "new draft".to_string(),
        base_title: "old title".to_string(),
        draft_dirty: true,
        metadata_version: None,
        loading_version: true,
        submitting: false,
        error: None,
    };
    app.picker_epoch = 8;
    app.session_picker.as_mut().unwrap().epoch = 8;

    app.handle_event(AppEvent::SessionPickerVersionLoaded {
        epoch: 7,
        session_id: "s1".to_string(),
        intent: SessionPickerIntent::Rename,
        result: Ok(crate::api::VersionedSession {
            summary: bare_session("s1"),
            metadata_version: 99,
        }),
    })
    .await
    .unwrap();

    let SessionPickerMode::Rename {
        draft,
        metadata_version,
        loading_version,
        ..
    } = &app.session_picker.as_ref().unwrap().mode
    else {
        panic!("rename editor closed unexpectedly");
    };
    assert_eq!(draft, "new draft");
    assert!(metadata_version.is_none());
    assert!(*loading_version);
}

#[tokio::test]
async fn contextual_delete_confirmation_owns_input_then_returns_to_picker() {
    use crossterm::event::{MouseEvent, MouseEventKind};

    let mut session = bare_session("s1");
    session.title = "Delete me".to_string();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![
        session,
        bare_session("s2"),
        bare_session("s3"),
        bare_session("s4"),
    ]));
    app.handle_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert_eq!(app.pending_delete.as_ref().unwrap().0, "s1");

    app.handle_mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: 0,
        row: 0,
        modifiers: KeyModifiers::empty(),
    });
    assert_eq!(
        app.session_picker.as_ref().unwrap().selected,
        0,
        "delete confirmation must consume the wheel"
    );

    app.handle_key(key(KeyCode::Char('n'))).await.unwrap();
    assert!(app.pending_delete.is_none());
    assert!(app.session_picker.is_some());
    assert!(app.session_picker.as_ref().unwrap().query.is_empty());
}

#[tokio::test]
async fn late_action_completion_cannot_erase_a_newer_rename_editor() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![bare_session("s1")]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Rename {
        session_id: "s1".to_string(),
        draft: "keep this draft".to_string(),
        base_title: "old".to_string(),
        draft_dirty: true,
        metadata_version: Some(1),
        loading_version: false,
        submitting: false,
        error: None,
    };

    app.handle_event(AppEvent::ActionDone {
        outcome: Ok("older delete completed".to_string()),
        reload_tab: true,
        session_picker_epoch: Some(7),
    })
    .await
    .unwrap();

    let SessionPickerMode::Rename { draft, .. } = &app.session_picker.as_ref().unwrap().mode else {
        panic!("late generic completion erased the editor");
    };
    assert_eq!(draft, "keep this draft");
}

#[test]
fn session_picker_mouse_wheel_moves_filtered_selection() {
    use crossterm::event::{MouseEvent, MouseEventKind};

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(
        (0..6)
            .map(|index| bare_session(&format!("s{index}")))
            .collect(),
    ));
    app.handle_mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column: 0,
        row: 0,
        modifiers: KeyModifiers::empty(),
    });
    assert_eq!(app.session_picker.as_ref().unwrap().selected, 3);
}

#[test]
fn session_picker_renders_at_sixty_columns() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut session = bare_session("session-12345678");
    session.title = "很长的 Unicode 会话标题 for narrow terminals".to_string();
    session.model = "claude-sonnet-5".to_string();
    session.pinned = true;
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![session]));

    let backend = TestBackend::new(60, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(text.contains("Session picker"));
    assert!(text.contains("Unicode") || text.contains("很长"));
    assert!(text.contains("★"));
    assert!(text.contains("F2 rename"));
    assert!(text.contains("Esc"));
}

#[test]
fn session_picker_keeps_selection_error_and_both_footers_at_minimum_size() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let sessions = (0..30)
        .map(|index| {
            let mut session = bare_session(&format!("session-{index}"));
            session.title = format!("会话 {index} 🧭");
            session
        })
        .collect::<Vec<_>>();
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(sessions));
    let picker = app.session_picker.as_mut().unwrap();
    picker.selected = 15;
    picker.error = Some("load failed; Ctrl+R remains reachable".to_string());

    let backend = TestBackend::new(60, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();

    for needle in ["15 🧭", "load failed", "F2 rename", "Delete del", "Esc"] {
        assert!(text.contains(needle), "missing {needle:?}:\n{text}");
    }
    assert!(text.contains("more"), "window indicators missing:\n{text}");
}

#[test]
fn session_rename_renders_only_the_title_input_cursor() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![bare_session("s1")]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Rename {
        session_id: "s1".to_string(),
        draft: "New title".to_string(),
        base_title: "Old title".to_string(),
        draft_dirty: true,
        metadata_version: Some(1),
        loading_version: false,
        submitting: false,
        error: None,
    };

    let backend = TestBackend::new(80, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::layout::render_session_picker(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();

    assert!(text.contains("Title:"));
    assert!(!text.contains("Search:"));
    assert_eq!(text.matches('▏').count(), 1, "rename has one focused field");
}

#[test]
fn session_rename_saving_hides_cursor_and_disabled_shortcuts() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![bare_session("s1")]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Rename {
        session_id: "s1".to_string(),
        draft: "New title".to_string(),
        base_title: "Old title".to_string(),
        draft_dirty: true,
        metadata_version: Some(1),
        loading_version: false,
        submitting: true,
        error: None,
    };

    let backend = TestBackend::new(80, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::layout::render_session_picker(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();

    assert!(text.contains("Saving..."));
    assert!(!text.contains('▏'));
    assert!(!text.contains("Enter save"));
    assert!(!text.contains("Ctrl+R"));
    assert!(!text.contains("Esc"));
}

#[test]
fn session_pin_saving_hides_disabled_shortcuts() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.session_picker = Some(contextual_session_picker(vec![bare_session("s1")]));
    app.session_picker.as_mut().unwrap().mode = SessionPickerMode::Pinning {
        session_id: "s1".to_string(),
        target: true,
        loading_version: false,
        submitting: true,
        error: None,
    };

    let backend = TestBackend::new(80, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::layout::render_session_picker(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();

    assert!(text.contains("Pinning selected session..."));
    assert!(text.contains("Saving..."));
    assert!(!text.contains("Ctrl+R"));
    assert!(!text.contains("Esc"));
}

// ── Model picker ──

fn catalog_model(
    provider: &str,
    model: &str,
    display: &str,
    provider_display: &str,
) -> CatalogModel {
    CatalogModel {
        reference: CatalogModelRef {
            provider: provider.to_string(),
            model: model.to_string(),
        },
        display_name: display.to_string(),
        provider_display_name: provider_display.to_string(),
        capabilities: CatalogModelCapabilities::default(),
        source: None,
    }
}

fn reasoning_model(
    provider: &str,
    model: &str,
    display: &str,
    provider_display: &str,
) -> CatalogModel {
    let mut model = catalog_model(provider, model, display, provider_display);
    model.capabilities = CatalogModelCapabilities {
        supports_tools: true,
        supports_vision: true,
        supports_reasoning: true,
        supports_streaming: Some(true),
        max_context_tokens: Some(128_000),
        max_output_tokens: Some(16_384),
    };
    model.source = Some(CatalogModelSource::Upstream);
    model
}

fn model_picker(models: Vec<CatalogModel>) -> ModelPicker {
    ModelPicker {
        epoch: 1,
        session_id: None,
        metadata_version: None,
        visible: (0..models.len()).collect(),
        models,
        query: String::new(),
        selected: 0,
        reasoning_effort: None,
        reasoning_touched: false,
        loading: false,
        applying: false,
        error: None,
        hitboxes: RefCell::new(Vec::new()),
        mouse_pressed: None,
    }
}

/// `Ctrl+O` opens the picker only on the Chat tab. A running session may
/// still choose the model explicitly for its next turn.
#[tokio::test]
async fn ctrl_o_opens_model_picker_on_chat_tab_only() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Sessions;
    app.handle_key(KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.model_picker.is_none(), "Ctrl+O is Chat-tab only");

    app.tab = Tab::Chat;
    let (event_tx, _event_rx) = tokio::sync::mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);
    app.handle_key(KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    let picker = app.model_picker.as_ref().expect("Ctrl+O opens on Chat");
    assert!(picker.loading, "opens immediately with loading: true");
    assert!(picker.models.is_empty());
}

#[tokio::test]
async fn ctrl_o_targets_visible_session_while_streaming() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.tab = Tab::Chat;
    app.chat.streaming = true;
    app.handle_key(KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL))
        .await
        .unwrap();
    assert!(app.model_picker.is_some());
}

#[tokio::test]
async fn model_picker_filters_150_grouped_entries_with_stable_selection() {
    let providers = ["alpha-unique", "beta-unique", "gamma-unique"];
    let models = (0..150)
        .map(|index| {
            let provider = providers[index % providers.len()];
            catalog_model(
                provider,
                &format!("model-{index}"),
                &format!("Display {index}"),
                provider,
            )
        })
        .collect::<Vec<_>>();
    let target_key = ("alpha-unique".to_string(), "model-117".to_string());
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(models));
    let target_index = app
        .model_picker
        .as_ref()
        .unwrap()
        .models
        .iter()
        .position(|model| model_key(model) == target_key)
        .unwrap();
    app.model_picker.as_mut().unwrap().selected = target_index;

    for character in "alpha-unique".chars() {
        app.handle_model_picker_key(key(KeyCode::Char(character)))
            .await
            .unwrap();
    }

    let picker = app.model_picker.as_ref().unwrap();
    assert_eq!(picker.models.len(), 150);
    assert_eq!(picker.visible.len(), 50);
    assert_eq!(model_key(picker.selected_model().unwrap()), target_key);
    assert!(
        picker.visible.windows(2).all(|pair| pair[0] < pair[1]),
        "filter must preserve grouped catalog order"
    );
}

#[tokio::test]
async fn model_patch_failure_preserves_query_selection_and_underlying_chat() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("s1".to_string());
    app.chat.model = "old-model".to_string();
    app.chat.textarea.input(key(KeyCode::Char('d')));
    app.model_picker = Some(model_picker(vec![
        catalog_model("openai", "gpt-4.1", "GPT-4.1", "OpenAI"),
        catalog_model(
            "anthropic",
            "claude-sonnet-5",
            "Claude Sonnet 5",
            "Anthropic",
        ),
    ]));
    {
        let picker = app.model_picker.as_mut().unwrap();
        picker.session_id = Some("s1".to_string());
        picker.query = "claude".to_string();
        picker.refresh_filter(None);
        picker.applying = true;
    }
    let selected_key = model_key(app.model_picker.as_ref().unwrap().selected_model().unwrap());

    app.handle_event(AppEvent::ModelPatched {
        epoch: 1,
        session_id: "s1".to_string(),
        model: catalog_model(
            "anthropic",
            "claude-sonnet-5",
            "Claude Sonnet 5",
            "Anthropic",
        ),
        reasoning_effort: None,
        result: Err(crate::api::SessionMutationFailure::protocol("offline")),
    })
    .await
    .unwrap();

    let picker = app.model_picker.as_ref().unwrap();
    assert_eq!(picker.query, "claude");
    assert_eq!(model_key(picker.selected_model().unwrap()), selected_key);
    assert!(!picker.applying);
    assert!(picker.error.as_deref().unwrap().contains("Enter retries"));
    assert_eq!(app.chat.model, "old-model");
    assert_eq!(app.chat.textarea.lines().join("\n"), "d");
}

#[tokio::test]
async fn model_patch_conflict_preserves_full_draft_and_requires_refresh() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("s1".to_string());
    app.chat.model = "old-model".to_string();
    app.chat.provider = Some("old-provider".to_string());
    app.chat.reasoning_effort = Some(ReasoningEffort::Low);
    let selected = reasoning_model("openai", "reasoner", "Reasoner", "OpenAI");
    app.model_picker = Some(model_picker(vec![selected.clone()]));
    {
        let picker = app.model_picker.as_mut().unwrap();
        picker.session_id = Some("s1".to_string());
        picker.metadata_version = Some(7);
        picker.query = "reason".to_string();
        picker.reasoning_effort = Some(ReasoningEffort::Max);
        picker.reasoning_touched = true;
        picker.applying = true;
    }

    app.handle_event(AppEvent::ModelPatched {
        epoch: 1,
        session_id: "s1".to_string(),
        model: selected,
        reasoning_effort: Some(ReasoningEffort::Max),
        result: Err(crate::api::SessionMutationFailure::test_conflict(8)),
    })
    .await
    .unwrap();

    let picker = app.model_picker.as_ref().expect("conflict is recoverable");
    assert_eq!(picker.query, "reason");
    assert_eq!(picker.reasoning_effort, Some(ReasoningEffort::Max));
    assert!(picker.reasoning_touched);
    assert_eq!(picker.metadata_version, None, "stale ETag cannot be reused");
    assert!(picker.error.as_deref().unwrap().contains("another client"));
    assert_eq!(app.chat.model, "old-model");
    assert_eq!(app.chat.provider.as_deref(), Some("old-provider"));
    assert_eq!(app.chat.reasoning_effort, Some(ReasoningEffort::Low));
}

#[tokio::test]
async fn successful_profile_patch_commits_only_the_exact_server_profile() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("s1".to_string());
    app.chat.model = "old-model".to_string();
    let selected = reasoning_model("openai", "reasoner", "Reasoner", "OpenAI");
    app.model_picker = Some(model_picker(vec![selected.clone()]));
    {
        let picker = app.model_picker.as_mut().unwrap();
        picker.session_id = Some("s1".to_string());
        picker.metadata_version = Some(3);
        picker.reasoning_effort = Some(ReasoningEffort::High);
        picker.applying = true;
    }
    let mut summary = bare_session("s1");
    summary.model = "reasoner".to_string();
    summary.provider = Some("openai".to_string());
    summary.model_ref = Some(CatalogModelRef {
        provider: "openai".to_string(),
        model: "reasoner".to_string(),
    });
    summary.reasoning_effort = Some(ReasoningEffort::High);

    app.handle_event(AppEvent::ModelPatched {
        epoch: 1,
        session_id: "s1".to_string(),
        model: selected,
        reasoning_effort: Some(ReasoningEffort::High),
        result: Ok(crate::api::VersionedSession {
            summary,
            metadata_version: 4,
        }),
    })
    .await
    .unwrap();

    assert!(app.model_picker.is_none());
    assert_eq!(app.chat.model, "reasoner");
    assert_eq!(app.chat.provider.as_deref(), Some("openai"));
    assert_eq!(app.chat.reasoning_effort, Some(ReasoningEffort::High));
    assert!(app.status_message.contains("reasoning high"));
}

#[tokio::test]
async fn session_switch_invalidates_an_in_flight_model_patch() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-a".to_string());
    app.chat.model = "model-a".to_string();
    app.chat.provider = Some("provider-a".to_string());
    app.chat.reasoning_effort = Some(ReasoningEffort::Low);
    app.model_picker = Some(model_picker(vec![catalog_model(
        "provider-a",
        "selected-for-a",
        "Selected for A",
        "Provider A",
    )]));
    app.model_picker.as_mut().unwrap().applying = true;
    app.opening_session_id = Some("session-b".to_string());

    app.handle_event(AppEvent::SessionOpened {
        session_id: "session-b".to_string(),
        epoch: 0,
        result: Ok(OpenedSession {
            parent_session_id: None,
            model: "model-b".to_string(),
            provider: Some("provider-b".to_string()),
            reasoning_effort: Some(ReasoningEffort::Xhigh),
            ..opened(vec![])
        }),
    })
    .await
    .unwrap();
    assert!(app.model_picker.is_none());

    app.handle_event(AppEvent::ModelPatched {
        epoch: 1,
        session_id: "session-a".to_string(),
        model: catalog_model(
            "provider-a",
            "selected-for-a",
            "Selected for A",
            "Provider A",
        ),
        reasoning_effort: None,
        result: Ok(crate::api::VersionedSession {
            summary: bare_session("session-a"),
            metadata_version: 2,
        }),
    })
    .await
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("session-b"));
    assert_eq!(app.chat.model, "model-b");
    assert_eq!(app.chat.provider.as_deref(), Some("provider-b"));
    assert_eq!(app.chat.reasoning_effort, Some(ReasoningEffort::Xhigh));
}

#[test]
fn duplicate_model_ids_require_provider_identity_for_current_group() {
    let models = vec![
        catalog_model("provider-a", "shared", "Shared A", "Provider A"),
        catalog_model("provider-b", "shared", "Shared B", "Provider B"),
    ];
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.model = "shared".to_string();
    app.model_picker = Some(model_picker(models));

    assert!(app
        .model_picker
        .as_ref()
        .unwrap()
        .models
        .iter()
        .all(|model| app.model_group_label(model) != "Current"));

    app.chat.provider = Some("provider-b".to_string());
    let labels = app
        .model_picker
        .as_ref()
        .unwrap()
        .models
        .iter()
        .map(|model| app.model_group_label(model))
        .collect::<Vec<_>>();
    assert_eq!(labels, vec!["Provider: Provider A", "Current"]);
}

#[test]
fn model_picker_renders_current_recent_and_provider_groups() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let current = catalog_model("openai", "current", "Current Model", "OpenAI");
    let recent = catalog_model("anthropic", "recent", "Recent Model", "Anthropic");
    let provider = catalog_model("local", "other", "Other Model", "Local");
    let mut models = vec![provider, recent.clone(), current];
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.model = "current".to_string();
    app.recent_models.push_back(model_key(&recent));
    let current = current_model_key(&models, app.chat.provider.as_deref(), &app.chat.model);
    sort_catalog_models(&mut models, current.as_ref(), &app.recent_models);
    app.model_picker = Some(model_picker(models));

    let backend = TestBackend::new(120, 30);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(text.contains("Current"));
    assert!(text.contains("Recent"));
    assert!(text.contains("Provider: Local"));
}

/// `↑/↓` move the selection (clamped); `Enter` applies the highlighted
/// model — `chat.model` keeps the plain model id while `chat.provider`
/// keeps its paired provider, matching the server's separate compatibility
/// fields without collapsing identity into a synthetic string.
#[tokio::test]
async fn model_picker_navigation_and_enter_applies() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![
        catalog_model("openai", "gpt-4.1", "GPT-4.1", "OpenAI"),
        catalog_model(
            "anthropic",
            "claude-sonnet-5",
            "Claude Sonnet 5",
            "Anthropic",
        ),
    ]));

    app.handle_model_picker_key(key(KeyCode::Down))
        .await
        .unwrap();
    assert_eq!(app.model_picker.as_ref().unwrap().selected, 1);
    app.handle_model_picker_key(key(KeyCode::Down))
        .await
        .unwrap();
    assert_eq!(
        app.model_picker.as_ref().unwrap().selected,
        1,
        "clamped at the last index"
    );
    app.handle_model_picker_key(key(KeyCode::Up)).await.unwrap();
    assert_eq!(app.model_picker.as_ref().unwrap().selected, 0);

    app.handle_model_picker_key(key(KeyCode::Down))
        .await
        .unwrap();
    app.handle_model_picker_key(key(KeyCode::Enter))
        .await
        .unwrap();

    assert!(app.model_picker.is_none(), "Enter closes the picker");
    assert_eq!(
        app.chat.model, "claude-sonnet-5",
        "chat.model gets the plain model id, not provider/model"
    );
    assert_eq!(app.chat.provider.as_deref(), Some("anthropic"));
    assert_eq!(
        app.status_message,
        "Model: Claude Sonnet 5 (Anthropic) · reasoning provider default"
    );
}

#[tokio::test]
async fn reasoning_selector_visits_every_canonical_effort_and_clamps() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![reasoning_model(
        "openai", "reasoner", "Reasoner", "OpenAI",
    )]));

    let expected = [
        Some(ReasoningEffort::Disabled),
        Some(ReasoningEffort::Low),
        Some(ReasoningEffort::Medium),
        Some(ReasoningEffort::High),
        Some(ReasoningEffort::Xhigh),
        Some(ReasoningEffort::Max),
    ];
    for effort in expected {
        app.handle_model_picker_key(key(KeyCode::Right))
            .await
            .unwrap();
        let picker = app.model_picker.as_ref().unwrap();
        assert_eq!(picker.reasoning_effort, effort);
        assert!(picker.reasoning_touched);
    }
    app.handle_model_picker_key(key(KeyCode::Right))
        .await
        .unwrap();
    assert_eq!(
        app.model_picker.as_ref().unwrap().reasoning_effort,
        Some(ReasoningEffort::Max),
        "selector clamps at max"
    );
    for effort in [
        Some(ReasoningEffort::Xhigh),
        Some(ReasoningEffort::High),
        Some(ReasoningEffort::Medium),
        Some(ReasoningEffort::Low),
        Some(ReasoningEffort::Disabled),
        None,
    ] {
        app.handle_model_picker_key(key(KeyCode::Left))
            .await
            .unwrap();
        assert_eq!(app.model_picker.as_ref().unwrap().reasoning_effort, effort);
    }
}

#[tokio::test]
async fn unsupported_model_requires_explicit_default_before_apply() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.model = "reasoner".to_string();
    app.chat.provider = Some("openai".to_string());
    app.chat.reasoning_effort = Some(ReasoningEffort::High);
    app.model_picker = Some(model_picker(vec![catalog_model(
        "local",
        "plain-model",
        "Plain Model",
        "Local",
    )]));
    {
        let picker = app.model_picker.as_mut().unwrap();
        picker.reasoning_effort = Some(ReasoningEffort::High);
    }

    app.handle_model_picker_key(key(KeyCode::Enter))
        .await
        .unwrap();
    let picker = app
        .model_picker
        .as_ref()
        .expect("unsupported draft stays open");
    assert_eq!(picker.reasoning_effort, Some(ReasoningEffort::High));
    assert!(picker
        .error
        .as_deref()
        .unwrap()
        .contains("does not support"));
    assert_eq!(app.chat.model, "reasoner");

    app.handle_model_picker_key(key(KeyCode::Left))
        .await
        .unwrap();
    let picker = app.model_picker.as_ref().unwrap();
    assert_eq!(picker.reasoning_effort, None);
    assert!(picker.reasoning_touched, "default resolution is explicit");
    app.handle_model_picker_key(key(KeyCode::Enter))
        .await
        .unwrap();
    assert!(app.model_picker.is_none());
    assert_eq!(app.chat.model, "plain-model");
    assert_eq!(app.chat.provider.as_deref(), Some("local"));
    assert_eq!(app.chat.reasoning_effort, None);
}

/// `Enter` while the catalog is still loading (empty list) is a no-op —
/// there's nothing to apply, and the picker stays open.
#[tokio::test]
async fn model_picker_enter_while_loading_is_noop() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![]));
    app.model_picker.as_mut().unwrap().loading = true;
    app.handle_model_picker_key(key(KeyCode::Enter))
        .await
        .unwrap();
    assert!(
        app.model_picker.is_some(),
        "no models to apply yet — picker stays open"
    );
}

#[tokio::test]
async fn model_picker_ctrl_r_refreshes_a_nonempty_catalog_with_no_matches() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.picker_epoch = 1;
    app.model_picker = Some(model_picker(vec![catalog_model(
        "openai", "gpt-4.1", "GPT-4.1", "OpenAI",
    )]));
    {
        let picker = app.model_picker.as_mut().unwrap();
        picker.query = "no-such-model".to_string();
        picker.refresh_filter(None);
        assert!(picker.visible.is_empty());
    }

    app.handle_model_picker_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL))
        .await
        .unwrap();

    let picker = app.model_picker.as_ref().unwrap();
    assert_eq!(picker.epoch, 2, "Ctrl+R must dispatch a catalog reload");
    assert!(
        picker
            .error
            .as_deref()
            .is_some_and(|error| error.contains("not attached")),
        "the test has no event loop, proving reload reached load_model_catalog"
    );
}

#[test]
fn model_picker_no_match_refreshing_hides_the_disabled_retry_shortcut() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![catalog_model(
        "openai", "gpt-4.1", "GPT-4.1", "OpenAI",
    )]));
    {
        let picker = app.model_picker.as_mut().unwrap();
        picker.query = "no-such-model".to_string();
        picker.refresh_filter(None);
        picker.loading = true;
    }

    let backend = TestBackend::new(80, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::layout::render_model_picker(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();

    assert!(text.contains("Refreshing model catalog..."));
    assert!(text.contains("Esc cancel"));
    assert!(!text.contains("Ctrl+R"));
}

/// `Esc` closes the picker without touching `chat.model`.
#[tokio::test]
async fn model_picker_esc_leaves_model_unchanged() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.model = "old-model".to_string();
    app.chat.reasoning_effort = Some(ReasoningEffort::Medium);
    app.chat.textarea.input(key(KeyCode::Char('d')));
    app.chat.scroll_offset = 9;
    app.status_message = "Keep model status".to_string();
    app.model_picker = Some(model_picker(vec![catalog_model(
        "openai", "gpt-4.1", "GPT-4.1", "OpenAI",
    )]));
    app.model_picker.as_mut().unwrap().reasoning_effort = Some(ReasoningEffort::Max);

    app.handle_model_picker_key(key(KeyCode::Esc))
        .await
        .unwrap();

    assert!(app.model_picker.is_none());
    assert_eq!(app.chat.model, "old-model", "Esc must not change the model");
    assert_eq!(
        app.chat.reasoning_effort,
        Some(ReasoningEffort::Medium),
        "Esc must not commit the reasoning draft"
    );
    assert_eq!(app.chat.textarea.lines().join("\n"), "d");
    assert_eq!(app.chat.scroll_offset, 9);
    assert_eq!(app.status_message, "Keep model status");
}

/// Catalog failures remain recoverable without losing the query/selection.
#[tokio::test]
async fn catalog_loaded_err_stays_open_with_retry() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![]));
    app.model_picker.as_mut().unwrap().loading = true;

    app.handle_event(AppEvent::CatalogLoaded {
        epoch: 1,
        session_id: None,
        result: Err("connection refused".to_string()),
        session: None,
    })
    .await
    .unwrap();

    let picker = app.model_picker.as_ref().expect("recoverable picker");
    assert!(!picker.loading);
    assert!(picker
        .error
        .as_deref()
        .unwrap()
        .contains("connection refused"));
}

/// An empty catalog stays open with an explicit retry action.
#[tokio::test]
async fn catalog_loaded_empty_stays_open_with_retry() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![]));
    app.model_picker.as_mut().unwrap().loading = true;

    app.handle_event(AppEvent::CatalogLoaded {
        epoch: 1,
        session_id: None,
        result: Ok(ProviderCatalog { models: vec![] }),
        session: None,
    })
    .await
    .unwrap();

    let picker = app.model_picker.as_ref().expect("recoverable picker");
    assert!(picker.models.is_empty());
    assert!(picker.error.as_deref().unwrap().contains("No models"));
}

#[tokio::test]
async fn catalog_reload_installs_the_versioned_stored_profile() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("s1".to_string());
    app.chat.model = "stale".to_string();
    app.model_picker = Some(model_picker(vec![]));
    app.model_picker.as_mut().unwrap().session_id = Some("s1".to_string());
    let mut summary = bare_session("s1");
    summary.model = "reasoner".to_string();
    summary.model_ref = Some(CatalogModelRef {
        provider: "openai".to_string(),
        model: "reasoner".to_string(),
    });
    summary.reasoning_effort = Some(ReasoningEffort::Xhigh);

    app.handle_event(AppEvent::CatalogLoaded {
        epoch: 1,
        session_id: Some("s1".to_string()),
        result: Ok(ProviderCatalog {
            models: vec![reasoning_model("openai", "reasoner", "Reasoner", "OpenAI")],
        }),
        session: Some(Ok(crate::api::VersionedSession {
            summary,
            metadata_version: 11,
        })),
    })
    .await
    .unwrap();

    assert_eq!(app.chat.model, "reasoner");
    assert_eq!(app.chat.provider.as_deref(), Some("openai"));
    assert_eq!(app.chat.reasoning_effort, Some(ReasoningEffort::Xhigh));
    let picker = app.model_picker.as_ref().unwrap();
    assert_eq!(picker.metadata_version, Some(11));
    assert_eq!(picker.reasoning_effort, Some(ReasoningEffort::Xhigh));
    assert_eq!(picker.reasoning_label(), "xhigh");
}

#[tokio::test]
async fn stale_catalog_epoch_cannot_overwrite_the_visible_session_profile() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("s1".to_string());
    app.chat.model = "current".to_string();
    app.chat.provider = Some("current-provider".to_string());
    app.chat.reasoning_effort = Some(ReasoningEffort::Low);
    app.model_picker = Some(model_picker(vec![]));
    {
        let picker = app.model_picker.as_mut().unwrap();
        picker.epoch = 2;
        picker.session_id = Some("s1".to_string());
    }
    let mut stale = bare_session("s1");
    stale.model = "stale".to_string();
    stale.provider = Some("stale-provider".to_string());
    stale.reasoning_effort = Some(ReasoningEffort::Max);

    app.handle_event(AppEvent::CatalogLoaded {
        epoch: 1,
        session_id: Some("s1".to_string()),
        result: Ok(ProviderCatalog::default()),
        session: Some(Ok(crate::api::VersionedSession {
            summary: stale,
            metadata_version: 99,
        })),
    })
    .await
    .unwrap();

    assert_eq!(app.chat.model, "current");
    assert_eq!(app.chat.provider.as_deref(), Some("current-provider"));
    assert_eq!(app.chat.reasoning_effort, Some(ReasoningEffort::Low));
    assert_eq!(app.model_picker.as_ref().unwrap().metadata_version, None);
}

/// A catalog fetch that lands after the picker was already dismissed
/// (`Esc`) must not reopen it.
#[tokio::test]
async fn catalog_loaded_dropped_if_picker_already_closed() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    assert!(app.model_picker.is_none());

    app.handle_event(AppEvent::CatalogLoaded {
        epoch: 1,
        session_id: None,
        result: Ok(ProviderCatalog {
            models: vec![catalog_model("openai", "gpt-4.1", "GPT-4.1", "OpenAI")],
        }),
        session: None,
    })
    .await
    .unwrap();

    assert!(
        app.model_picker.is_none(),
        "a stale fetch must not reopen a closed picker"
    );
}

#[test]
fn model_picker_renders_model_row() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![catalog_model(
        "openai", "gpt-4.1", "GPT-4.1", "OpenAI",
    )]));

    let backend = TestBackend::new(60, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| crate::ui::render(f, &app)).unwrap();

    let buf = terminal.backend().buffer().clone();
    let text: String = buf.content().iter().map(|c| c.symbol()).collect();
    assert!(text.contains("openai/gpt-4.1"), "provider/model id missing");
    assert!(
        text.contains("capabilities unknown"),
        "text capability badge missing"
    );
    assert!(text.contains("Esc cancel"), "narrow footer was clipped");
}

#[test]
fn model_picker_exposes_text_capabilities_and_reasoning_at_common_widths() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    for width in [60, 80, 120] {
        let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
        app.model_picker = Some(model_picker(vec![reasoning_model(
            "oa",
            "r",
            "A deliberately very long friendly model name",
            "A deliberately very long provider display name",
        )]));
        let backend = TestBackend::new(width, 28);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        let text = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect::<String>();

        for needle in [
            "oa/r",
            "tools",
            "vision",
            "reasoning",
            "Reasoning:",
            "default",
            "low",
            "medium",
            "high",
            "xhigh",
            "max",
            "Esc cancel",
        ] {
            assert!(
                text.contains(needle),
                "{width}-column picker omitted {needle:?}:\n{text}"
            );
        }
    }
}

#[test]
fn mouse_selects_model_reasoning_and_applies_the_profile() {
    use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![
        catalog_model("local", "plain", "Plain", "Local"),
        reasoning_model("openai", "reasoner", "Reasoner", "OpenAI"),
    ]));
    let backend = TestBackend::new(100, 28);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();

    let hitbox = |app: &App, kind: ModelPickerHitboxKind| {
        app.model_picker
            .as_ref()
            .unwrap()
            .hitboxes
            .borrow()
            .iter()
            .find(|hitbox| hitbox.kind == kind)
            .cloned()
            .unwrap_or_else(|| panic!("missing hitbox {kind:?}"))
    };
    let click = |app: &mut App, hitbox: &ModelPickerHitbox| {
        for kind in [
            MouseEventKind::Down(MouseButton::Left),
            MouseEventKind::Up(MouseButton::Left),
        ] {
            app.handle_mouse(MouseEvent {
                kind,
                column: hitbox.x,
                row: hitbox.y,
                modifiers: KeyModifiers::empty(),
            });
        }
    };

    let model_hitbox = hitbox(&app, ModelPickerHitboxKind::Model(1));
    click(&mut app, &model_hitbox);
    assert_eq!(app.model_picker.as_ref().unwrap().selected, 1);
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let reasoning_hitbox = hitbox(
        &app,
        ModelPickerHitboxKind::Reasoning(Some(ReasoningEffort::Max)),
    );
    click(&mut app, &reasoning_hitbox);
    assert_eq!(
        app.model_picker.as_ref().unwrap().reasoning_effort,
        Some(ReasoningEffort::Max)
    );
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let apply_hitbox = hitbox(&app, ModelPickerHitboxKind::Apply);
    click(&mut app, &apply_hitbox);

    assert!(app.model_picker.is_none());
    assert_eq!(app.chat.model, "reasoner");
    assert_eq!(app.chat.provider.as_deref(), Some("openai"));
    assert_eq!(app.chat.reasoning_effort, Some(ReasoningEffort::Max));
}

#[test]
fn chat_hud_distinguishes_reasoning_override_from_provider_default() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.model = "reasoner".to_string();
    app.chat.provider = Some("openai".to_string());
    app.chat.reasoning_effort = Some(ReasoningEffort::High);
    let mut terminal = Terminal::new(TestBackend::new(120, 1)).unwrap();
    terminal
        .draw(|frame| {
            let area = frame.area();
            crate::ui::layout::render_status_info(frame, area, &app);
        })
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(text.contains("model openai/reasoner"));
    assert!(text.contains("reasoning high (override)"));

    app.chat.reasoning_effort = None;
    terminal
        .draw(|frame| {
            let area = frame.area();
            crate::ui::layout::render_status_info(frame, area, &app);
        })
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(text.contains("reasoning provider default (default)"));

    app.chat.provider = None;
    terminal
        .draw(|frame| {
            let area = frame.area();
            crate::ui::layout::render_status_info(frame, area, &app);
        })
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(text.contains("model reasoner"));
    assert!(text.contains("reasoning provider default (default)"));
}

#[test]
fn model_picker_keeps_no_match_recovery_and_error_at_minimum_size() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.model_picker = Some(model_picker(vec![catalog_model(
        "provider-with-long-id",
        "model-with-long-id",
        "Readable model",
        "Readable provider",
    )]));
    let picker = app.model_picker.as_mut().unwrap();
    picker.query = "no-match".to_string();
    picker.refresh_filter(None);
    picker.error = Some("catalog failed but recovery remains available".to_string());

    let backend = TestBackend::new(60, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect::<String>();

    for needle in [
        "No models match",
        "Ctrl+U",
        "Ctrl+R",
        "Esc cancel",
        "catalog failed",
    ] {
        assert!(text.contains(needle), "missing {needle:?}:\n{text}");
    }
}

#[tokio::test]
async fn two_session_streams_reduce_out_of_order_without_foreground_overwrite() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-a".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn-a".to_string());
    app.chat.model = "model-a".to_string();
    app.chat.permission_mode = SessionPermissionMode::Auto;
    app.chat.messages.push(asst_msg("A history"));
    app.chat.textarea.input(key(KeyCode::Char('a')));
    app.chat.scroll_offset = 13;
    app.chat.auto_scroll = false;
    app.sse_epoch = 11;
    let (a_tx, a_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
    app.sse_tx = Some(a_tx);
    app.sse_rx = Some(a_rx);
    app.sse_task = Some(tokio::spawn(std::future::pending()));

    app.new_session();
    app.chat.session_id = Some("session-b".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn-b".to_string());
    app.chat.model = "model-b".to_string();
    app.chat.permission_mode = SessionPermissionMode::Bypass;
    app.chat.bypass_permissions = true;
    app.chat.textarea.input(key(KeyCode::Char('b')));
    app.chat.scroll_offset = 4;
    app.sse_epoch = 22;
    let (b_tx, b_rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
    app.sse_tx = Some(b_tx);
    app.sse_rx = Some(b_rx);
    app.sse_task = Some(tokio::spawn(std::future::pending()));

    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "session-a".to_string(),
        stream_epoch: 11,
        event: Box::new(AgentEvent::Token {
            content: "alpha".to_string(),
        }),
    })
    .unwrap();
    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "session-b".to_string(),
        stream_epoch: 22,
        event: Box::new(AgentEvent::Token {
            content: "beta".to_string(),
        }),
    })
    .unwrap();
    // A queued event from A's superseded generation is ignored even while
    // B remains the foreground session.
    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "session-a".to_string(),
        stream_epoch: 10,
        event: Box::new(AgentEvent::Token {
            content: "stale".to_string(),
        }),
    })
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("session-b"));
    assert_eq!(app.chat.current_response, "beta");
    assert_eq!(app.chat.textarea.lines().join("\n"), "b");
    let a = app.session_views.get("session-a").unwrap();
    assert_eq!(a.chat.current_response, "alpha");
    assert_eq!(a.chat.textarea.lines().join("\n"), "a");
    assert_eq!(a.chat.scroll_offset, 13);
    assert_eq!(a.chat.background_unread, 1);

    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "session-a".to_string(),
        stream_epoch: 11,
        event: Box::new(AgentEvent::Complete {
            usage: TokenUsage {
                prompt_tokens: 1,
                completion_tokens: 1,
                total_tokens: 2,
            },
        }),
    })
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("session-b"));
    assert!(app.chat.streaming, "B keeps running after A completes");
    let completion = app
        .notifications
        .last()
        .expect("background completion notice");
    assert_eq!(completion.session_id.as_deref(), Some("session-a"));
    assert!(completion.text.contains("Background run completed"));

    app.notifications_visible = true;
    app.handle_notifications_key(key(KeyCode::Enter));
    assert_eq!(app.chat.session_id.as_deref(), Some("session-a"));
    assert_eq!(app.chat.textarea.lines().join("\n"), "a");
    assert_eq!(app.chat.scroll_offset, 13);
    assert_eq!(app.chat.model, "model-a");
    assert_eq!(app.chat.permission_mode, SessionPermissionMode::Auto);
    assert!(!app.chat.streaming);
    assert_eq!(app.chat.messages.last().unwrap().content, "alpha");
    let b = app
        .session_views
        .get("session-b")
        .expect("B parked on jump");
    assert!(b.chat.streaming);
    assert_eq!(b.chat.current_response, "beta");
    assert_eq!(b.chat.textarea.lines().join("\n"), "b");
    assert_eq!(b.chat.model, "model-b");
    assert_eq!(b.chat.permission_mode, SessionPermissionMode::Bypass);
}

#[tokio::test]
async fn background_permission_is_queued_for_its_session_and_marks_unread() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("permission-a".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.sse_epoch = 5;
    app.new_session();
    app.chat.session_id = Some("visible-b".to_string());
    app.chat.history_loaded = true;

    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "permission-a".to_string(),
        stream_epoch: 5,
        event: Box::new(AgentEvent::NeedClarification {
            question: "Allow command?".to_string(),
            options: Some(vec!["Allow".to_string(), "Deny".to_string()]),
            tool_call_id: Some("permission-1".to_string()),
            tool_name: Some("execute_command".to_string()),
            allow_custom: false,
            source: Some("permission".to_string()),
        }),
    })
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("visible-b"));
    assert!(app.pending_question.is_none());
    let permission = app.session_views.get("permission-a").unwrap();
    assert!(permission.pending_question.is_some());
    assert_eq!(permission.chat.background_unread, 1);
    let activity = app.session_activity("permission-a").unwrap();
    assert_eq!(activity.status, SessionActivityStatus::Waiting);
    let notice = app.notifications.last().expect("permission notification");
    assert_eq!(notice.session_id.as_deref(), Some("permission-a"));
    assert_eq!(notice.level, NoticeLevel::Warn);

    let notices_before_pause_complete = app.notifications.len();
    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "permission-a".to_string(),
        stream_epoch: 5,
        event: Box::new(AgentEvent::Complete {
            usage: TokenUsage {
                prompt_tokens: 1,
                completion_tokens: 1,
                total_tokens: 2,
            },
        }),
    })
    .unwrap();
    assert!(app.session_views["permission-a"].chat.streaming);
    assert!(!app.notifications[notices_before_pause_complete..]
        .iter()
        .any(|notice| notice.text.contains("Background run completed")));
}

#[tokio::test]
async fn background_delete_and_late_chat_failure_never_mutate_visible_session() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn-a".to_string());
    let context_a = app.chat.context_id;
    app.new_session();
    app.chat.session_id = Some("visible-b".to_string());
    app.chat.history_loaded = true;
    app.chat.messages.push(asst_msg("B stays"));

    app.handle_event(AppEvent::ChatStarted {
        context_id: context_a,
        turn_id: "turn-a".to_string(),
        result: Err("late failure".to_string()),
    })
    .await
    .unwrap();
    assert_eq!(app.chat.session_id.as_deref(), Some("visible-b"));
    assert_eq!(app.chat.messages[0].content, "B stays");

    app.chat.streaming = false;
    app.new_session();
    app.chat.session_id = Some("visible-c".to_string());
    app.chat.history_loaded = true;
    app.handle_event(AppEvent::SessionDeleted {
        session_id: "visible-b".to_string(),
        result: Ok(()),
        session_picker_epoch: None,
    })
    .await
    .unwrap();
    assert!(!app.session_views.contains_key("visible-b"));
    assert_eq!(app.chat.session_id.as_deref(), Some("visible-c"));
}

#[tokio::test]
async fn failed_background_first_chat_can_be_reopened_from_its_notification() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn-local".to_string());
    app.chat.messages.push(asst_msg("original prompt"));
    let origin_context_id = app.chat.context_id;

    app.new_session();
    app.chat.session_id = Some("visible-session".to_string());
    app.chat.history_loaded = true;
    app.handle_event(AppEvent::ChatStarted {
        context_id: origin_context_id,
        turn_id: "turn-local".to_string(),
        result: Err("creation failed".to_string()),
    })
    .await
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("visible-session"));
    let notification = app.notifications.last().expect("failure notification");
    let local_key = format!("@local:{origin_context_id}");
    assert_eq!(notification.session_id.as_deref(), Some(local_key.as_str()));

    app.notifications_visible = true;
    app.handle_notifications_key(key(KeyCode::Enter));
    assert_eq!(app.chat.context_id, origin_context_id);
    assert!(app.chat.session_id.is_none());
    assert_eq!(app.chat.messages[0].content, "original prompt");
    assert!(app
        .chat
        .messages
        .last()
        .and_then(|message| message.terminal_status.as_deref())
        .is_some_and(|status| status.contains("creation failed")));
}

#[tokio::test]
async fn late_stop_result_finalizes_only_the_origin_session() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("stop-a".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn-a".to_string());
    app.chat.current_response = "A partial".to_string();
    app.sse_epoch = 41;
    app.new_session();

    app.chat.session_id = Some("run-b".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn-b".to_string());
    app.chat.current_response = "B partial".to_string();
    app.sse_epoch = 52;

    app.handle_event(AppEvent::StopFinished {
        session_id: "stop-a".to_string(),
        turn_id: "turn-a".to_string(),
        stream_epoch: 41,
        result: Ok(()),
    })
    .await
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("run-b"));
    assert!(app.chat.streaming);
    assert_eq!(app.chat.current_response, "B partial");
    let stopped = app.session_views.get("stop-a").unwrap();
    assert!(!stopped.chat.streaming);
    assert_eq!(
        stopped
            .chat
            .messages
            .last()
            .unwrap()
            .terminal_status
            .as_deref(),
        Some("stopped")
    );
}

#[tokio::test]
async fn stale_subscription_revisit_replaces_history_without_duplicates() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("stale-a".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.chat.current_turn_id = Some("turn-a".to_string());
    app.chat.messages.push(asst_msg("old persisted"));
    app.chat.current_response = "possibly duplicated partial".to_string();
    app.chat.textarea.input(key(KeyCode::Char('d')));
    app.chat.scroll_offset = 8;
    app.sse_epoch = 9;
    app.new_session();
    app.chat.session_id = Some("visible-b".to_string());
    app.chat.history_loaded = true;

    {
        let stale = app.session_views.get_mut("stale-a").unwrap();
        stale.needs_history_refresh = true;
        stale.stream_disconnected = true;
    }
    assert!(!app.activate_cached_session("stale-a"));
    assert_eq!(app.chat.session_id.as_deref(), Some("visible-b"));

    app.opening_session_id = Some("stale-a".to_string());
    app.handle_event(AppEvent::SessionOpened {
        session_id: "stale-a".to_string(),
        epoch: 0,
        result: Ok(opened(vec![asst_msg("authoritative once")])),
    })
    .await
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("stale-a"));
    assert_eq!(app.chat.messages.len(), 1);
    assert_eq!(app.chat.messages[0].content, "authoritative once");
    assert!(app.chat.current_response.is_empty());
    assert_eq!(app.chat.textarea.lines().join("\n"), "d");
    assert_eq!(app.chat.scroll_offset, 8);
    assert!(!app.active_needs_history_refresh);
}

#[tokio::test]
async fn evicted_runs_use_one_status_path_for_reconnect_terminal_and_permission_updates() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    for index in 0..10_u64 {
        app.chat.session_id = Some(format!("session-{index:02}"));
        app.chat.history_loaded = true;
        app.chat.streaming = true;
        app.chat.current_turn_id = Some(format!("turn-{index}"));
        app.sse_epoch = index + 1;
        let (tx, rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
        app.sse_tx = Some(tx);
        app.sse_rx = Some(rx);
        app.sse_task = Some(tokio::spawn(std::future::pending()));
        app.new_session();
    }
    let target = |app: &App, id: &str| {
        let context = app.session_views.get(id).expect("cached session");
        assert!(context.sse_task.is_none(), "old subscription was evicted");
        (context.chat.context_id, context.sse_epoch)
    };
    let (complete_context, complete_epoch) = target(&app, "session-00");
    let (permission_context, permission_epoch) = target(&app, "session-01");
    let summary =
        |id: &str, is_running: bool, has_pending_question: bool, last_run_status: Option<&str>| {
            let mut summary = bare_session(id);
            summary.is_running = is_running;
            summary.has_pending_question = has_pending_question;
            summary.last_run_status = last_run_status.map(str::to_string);
            summary
        };

    app.background_status_poll_epoch = 1;
    app.apply_background_statuses(
        1,
        1,
        vec![
            (
                complete_context,
                "session-00".to_string(),
                complete_epoch,
                Ok(summary("session-00", true, false, None)),
            ),
            (
                permission_context,
                "session-01".to_string(),
                permission_epoch,
                Ok(summary("session-01", true, false, None)),
            ),
        ],
    );
    assert_eq!(
        app.session_activity("session-00").unwrap().status,
        SessionActivityStatus::Running
    );
    assert!(app
        .notifications
        .iter()
        .any(|notice| notice.session_id.as_deref() == Some("session-00")
            && notice.text.contains("monitoring restored")));

    app.background_status_poll_epoch = 2;
    app.apply_background_statuses(
        2,
        2,
        vec![
            (
                complete_context,
                "session-00".to_string(),
                complete_epoch,
                Ok(summary("session-00", false, false, Some("completed"))),
            ),
            (
                permission_context,
                "session-01".to_string(),
                permission_epoch,
                Ok(summary("session-01", false, true, None)),
            ),
        ],
    );
    assert_eq!(
        app.session_activity("session-00").unwrap().status,
        SessionActivityStatus::Completed
    );
    assert_eq!(
        app.session_activity("session-01").unwrap().status,
        SessionActivityStatus::Waiting
    );
    assert!(app.notifications.iter().any(|notice| {
        notice.session_id.as_deref() == Some("session-01") && notice.level == NoticeLevel::Warn
    }));

    let pending = PendingQuestion {
        has_pending_question: true,
        question: "Approve?".to_string(),
        allow_custom: true,
        interaction_kind: Some(PendingInteractionKind::Clarification),
        ..Default::default()
    };
    app.session_views
        .get_mut("session-01")
        .unwrap()
        .pending_question = Some(ActiveQuestion::from_pending(
        "poll-question".to_string(),
        "session-01".to_string(),
        &pending,
        String::new(),
    ));

    app.background_status_poll_epoch = 3;
    app.apply_background_statuses(
        3,
        3,
        vec![(
            permission_context,
            "session-01".to_string(),
            permission_epoch,
            Ok(summary("session-01", false, false, Some("failed"))),
        )],
    );
    assert_eq!(
        app.session_activity("session-01").unwrap().status,
        SessionActivityStatus::Failed
    );
    assert!(app.session_views["session-01"].pending_question.is_none());
    assert!(app.notifications.iter().any(|notice| {
        notice.session_id.as_deref() == Some("session-01") && notice.level == NoticeLevel::Error
    }));
    let fresh_row = summary("session-01", false, false, Some("completed"));
    assert_eq!(
        app.session_activity_for_summary(&fresh_row).unwrap().status,
        SessionActivityStatus::Completed,
        "a fresh Sessions/picker summary outranks stale non-live cache state"
    );
    assert_eq!(app.status_message, "New session");
}

#[tokio::test]
async fn evicted_parent_stays_running_until_its_last_child_finishes() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("parent".to_string());
    app.chat.history_loaded = true;
    app.chat.parent_terminal_pending = true;
    app.chat.current_terminal_status = Some("completed".to_string());
    app.new_session();

    let context = app.session_views.get("parent").expect("cached parent");
    let context_id = context.chat.context_id;
    let stream_epoch = context.sse_epoch;
    let mut summary = bare_session("parent");
    summary.last_run_status = Some("completed".to_string());
    summary.running_child_count = 1;

    app.background_status_poll_epoch = 1;
    app.apply_background_statuses(
        1,
        1,
        vec![(
            context_id,
            "parent".to_string(),
            stream_epoch,
            Ok(summary.clone()),
        )],
    );

    let context = app.session_views.get("parent").unwrap();
    assert!(context.chat.parent_terminal_pending);
    assert_eq!(
        app.session_activity("parent").unwrap().status,
        SessionActivityStatus::Running
    );
    assert!(!app
        .notifications
        .iter()
        .any(|notice| notice.text.contains("Background run completed")));

    summary.running_child_count = 0;
    app.background_status_poll_epoch = 2;
    app.apply_background_statuses(
        2,
        2,
        vec![(context_id, "parent".to_string(), stream_epoch, Ok(summary))],
    );

    let context = app.session_views.get("parent").unwrap();
    assert!(!context.chat.parent_terminal_pending);
    assert_eq!(
        app.session_activity("parent").unwrap().status,
        SessionActivityStatus::Completed
    );
    assert!(app.notifications.iter().any(|notice| {
        notice.session_id.as_deref() == Some("parent")
            && notice.text.contains("Background run completed")
    }));
}

#[tokio::test]
async fn older_poll_cannot_roll_back_a_newer_sessions_summary() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("race".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.new_session();
    let context = app.session_views.get("race").unwrap();
    let context_id = context.chat.context_id;
    let stream_epoch = context.sse_epoch;

    let mut newer_running = bare_session("race");
    newer_running.is_running = true;
    app.observe_cached_summaries(&[newer_running], 2);

    let mut stale_completed = bare_session("race");
    stale_completed.last_run_status = Some("completed".to_string());
    app.background_status_poll_epoch = 1;
    app.apply_background_statuses(
        1,
        1,
        vec![(
            context_id,
            "race".to_string(),
            stream_epoch,
            Ok(stale_completed),
        )],
    );

    let context = app.session_views.get("race").unwrap();
    assert_eq!(context.chat.latest_summary_observation_epoch, 2);
    assert!(context.chat.streaming);
    assert_eq!(
        app.session_activity("race").unwrap().status,
        SessionActivityStatus::Running
    );
    assert!(!app
        .notifications
        .iter()
        .any(|notice| notice.text.contains("Background run completed")));
}

#[tokio::test]
async fn status_poll_skips_a_session_while_authoritative_resume_is_loading() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("opening".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.new_session();
    app.opening_session_id = Some("opening".to_string());
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.refresh_evicted_session_statuses();

    assert!(app.background_status_poll_task.is_none());
    assert_eq!(app.background_status_poll_epoch, 0);
    assert_eq!(app.summary_observation_epoch, 0);
}

#[test]
fn fresh_row_recovers_active_disconnected_status_without_live_sse() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("active".to_string());
    app.chat.streaming = true;
    app.stream_disconnected = true;
    let mut summary = bare_session("active");
    summary.last_run_status = Some("completed".to_string());

    assert_eq!(
        app.session_activity_for_summary(&summary).unwrap().status,
        SessionActivityStatus::Completed
    );
}

#[tokio::test]
async fn evicted_status_refresh_uses_one_in_flight_coordinator() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_test_http_path(&mut socket).await,
            "/api/v1/sessions/polled"
        );
        respond_test_http(
                &mut socket,
                "application/json",
                r#"{"session":{"id":"polled","model":"model","is_running":false,"has_pending_question":false,"last_run_status":"completed","message_count":2}}"#,
            )
            .await;
    });

    let mut app = App::new(BambooClient::new(&base_url));
    app.chat.session_id = Some("polled".to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.new_session();
    app.session_views
        .get_mut("polled")
        .unwrap()
        .stream_disconnected = true;
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    app.event_tx = Some(event_tx);

    app.refresh_evicted_session_statuses();
    app.refresh_evicted_session_statuses();
    assert_eq!(app.background_status_poll_epoch, 1);
    assert!(app.background_status_poll_task.is_some());
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), event_rx.recv())
        .await
        .expect("status poll should finish")
        .expect("event loop should stay open");
    app.handle_event(event).await.unwrap();
    assert!(app.background_status_poll_task.is_none());
    assert_eq!(
        app.session_activity("polled").unwrap().status,
        SessionActivityStatus::Completed
    );
    server.await.unwrap();
}

#[tokio::test]
async fn many_sessions_keep_state_and_subscription_resources_bounded() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    for index in 0..40_u64 {
        app.chat.session_id = Some(format!("session-{index:02}"));
        app.chat.history_loaded = true;
        app.chat.streaming = true;
        app.chat.current_turn_id = Some(format!("turn-{index}"));
        app.sse_epoch = index + 1;
        let (tx, rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
        app.sse_tx = Some(tx);
        app.sse_rx = Some(rx);
        app.sse_task = Some(tokio::spawn(std::future::pending()));
        app.new_session();
    }

    assert!(app.session_views.len() <= MAX_SESSION_UI_STATES);
    assert_eq!(app.session_view_order.len(), app.session_views.len());
    let subscriptions = app
        .session_views
        .values()
        .filter(|context| context.sse_task.is_some())
        .count()
        + usize::from(app.sse_task.is_some());
    assert!(subscriptions <= MAX_SESSION_SUBSCRIPTIONS);
    assert!(app
        .session_views
        .values()
        .filter_map(|context| context.sse_tx.as_ref())
        .all(|sender| sender.max_capacity() == SESSION_SSE_CHANNEL_CAPACITY));
    assert!(!app.session_views.contains_key("session-00"));
    assert!(app
        .session_views
        .values()
        .any(|context| context.needs_history_refresh));

    let backend = TestBackend::new(80, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    assert!(app.session_strip_activities().len() <= MAX_SESSION_SUBSCRIPTIONS);
}

#[tokio::test]
async fn background_sse_drain_preserves_explicit_lru_order() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    for index in 0..3_u64 {
        let session_id = format!("ordered-{index}");
        app.chat.session_id = Some(session_id.clone());
        app.chat.history_loaded = true;
        app.chat.streaming = true;
        app.chat.current_turn_id = Some(format!("turn-{index}"));
        app.sse_epoch = index + 1;
        let (tx, rx) = mpsc::channel(SESSION_SSE_CHANNEL_CAPACITY);
        app.sse_tx = Some(tx);
        app.sse_rx = Some(rx);
        app.sse_task = Some(tokio::spawn(std::future::pending()));
        app.new_session();
    }

    for index in 0..3_u64 {
        let session_id = format!("ordered-{index}");
        let sender = app
            .session_views
            .get(&session_id)
            .and_then(|context| context.sse_tx.clone())
            .expect("cached sender");
        sender
            .send(SessionSseEvent::Event {
                session_id,
                stream_epoch: index + 1,
                event: Box::new(AgentEvent::Token {
                    content: index.to_string(),
                }),
            })
            .await
            .unwrap();
    }
    assert!(app.prepare_frame(Instant::now(), false));

    assert_eq!(
        app.session_view_order.iter().cloned().collect::<Vec<_>>(),
        vec![
            "ordered-0".to_string(),
            "ordered-1".to_string(),
            "ordered-2".to_string(),
        ]
    );
    for index in 0..3_u64 {
        let session_id = format!("ordered-{index}");
        assert_eq!(
            app.session_views[&session_id].chat.current_response,
            index.to_string()
        );
    }
}
