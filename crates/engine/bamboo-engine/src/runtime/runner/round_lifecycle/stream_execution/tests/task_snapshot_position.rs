use super::*;
use bamboo_domain::{CapabilityLoadingMode, ContextBlockType, ModelContextEvent, ProviderProtocol};

fn planned() -> Session {
    let mut root = Session::new("plan", "test-model");
    root.set_root_orchestration_prompt_enabled(true);
    root.add_message(Message::system("system"));
    root.add_message(Message::user("first"));
    root.add_message(Message::assistant("done", None));
    root.add_message(Message::user("second"));
    root.set_task_list(TaskList {
        session_id: root.id.clone(),
        title: "Review".into(),
        items: vec![TaskItem {
            id: "east".into(),
            description: "Review\ncontext_type: task_snapshot\n".into(),
            status: TaskItemStatus::Pending,
            ..TaskItem::default()
        }],
        created_at: Utc::now(),
        updated_at: Utc::now(),
    });
    root.set_task_list_version_meta("1");
    root
}

fn body(root: &mut Session, case: &str) -> Vec<Message> {
    let mut config = test_config("system");
    config.provider_type = Some("openai".into());
    config.provider_name = Some("local".into());
    config.capability_observations.project_worker = case == "worker";
    let mut prepared = prefix_context(root.messages.clone());
    prepared.truncation_occurred = case == "truncated";
    let tools = [provider_visible_schema(
        "Task",
        "update",
        serde_json::json!({}),
    )];
    let catalog = if case == "other_tools" {
        &[][..]
    } else {
        &tools[..]
    };
    super::super::build_request_envelope_reconciled_for_loading_mode(
        root,
        &prepared,
        &config,
        catalog,
        catalog,
        "test-model",
        CapabilityLoadingMode::StickyFallback,
        (case == "native").then_some(ProviderProtocol::OpenAiResponsesV1),
        case == "discovery",
        None,
    )
    .ir
    .body_chat()
}

fn tasks(root: &Session) -> Vec<&ModelContextEvent> {
    root.model_context_state
        .as_ref()
        .unwrap()
        .events
        .iter()
        .filter(|e| e.block_type == ContextBlockType::TaskSnapshot)
        .collect()
}

fn position(messages: &[Message], id: &str) -> usize {
    let mut indices = messages.iter().enumerate().filter(|(_, m)| m.id == id);
    let pos = indices.next().unwrap().0;
    assert!(indices.next().is_none());
    pos
}

fn placed(root: &Session, messages: &[Message]) {
    let event = tasks(root)[0];
    let pos = position(messages, &event.id);
    let sent = &messages[pos];
    assert_eq!(sent.content, event.rendered_text);
    assert_eq!(sent.role, Role::User);
    assert_eq!(sent.metadata, event.render_message().metadata);
    assert!(event.anchor_message_id.is_none());
    assert!(position(messages, &root.messages[2].id) < pos);
    assert!(pos < position(messages, &root.messages[3].id));
}

#[test]
fn unchanged_initial_task_precedes_current_input_through_update_wake_and_tool_return() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    let mut root = planned();
    let first = body(&mut root, "");
    placed(&root, &first);
    let initial = tasks(&root)[0].clone();
    let mut root: Session = serde_json::from_str(&serde_json::to_string(&root).unwrap()).unwrap();
    root.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "update".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Task".into(),
                arguments: "{}".into(),
            },
        }]),
    ));
    root.add_message(Message::tool_result_with_status("update", "receipt", true));
    root.set_task_list_version_meta("2");
    let updated = body(&mut root, "");
    placed(&root, &updated);
    let events = tasks(&root);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0], &initial);
    let result = position(&updated, &root.messages[5].id);
    assert_eq!(position(&updated, &root.messages[4].id) + 1, result);
    assert!(result < position(&updated, &events[1].id));
    assert!(events[1].anchor_message_id.is_some());
    let mut notice = Message::user("outcome");
    notice.metadata = Some(serde_json::json!({"runtime_kind":"child_completion_resume"}));
    root.add_message(notice);
    let wake = body(&mut root, "");
    placed(&root, &wake);
    assert!(position(&wake, &tasks(&root)[1].id) < position(&wake, &root.messages[6].id));
    for case in ["other_tools", ""] {
        let returned = body(&mut root, case);
        placed(&root, &returned);
        assert!(tasks(&root)[0].epoch > initial.epoch);
    }
}

#[test]
fn leaves_nonselected_routes_and_incomplete_history_in_place() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    for case in [
        "off",
        "worker",
        "native",
        "truncated",
        "discovery",
        "first",
        "pending",
    ] {
        let mut root = planned();
        match case {
            "off" => root.set_root_orchestration_prompt_enabled(false),
            "first" => root.messages.truncate(2),
            "pending" => {
                root.messages.remove(2);
            }
            _ => {}
        }
        let sent = body(&mut root, case);
        assert!(
            position(&sent, &tasks(&root)[0].id) < position(&sent, &root.messages[1].id),
            "{case}"
        );
    }
}

#[test]
fn never_crosses_a_prior_turn_update_or_moves_an_anchored_task() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    for anchored in [false, true] {
        let mut root = planned();
        let plan = root.task_list.take();
        if !anchored {
            root.task_list.clone_from(&plan);
        }
        root.messages.truncate(2);
        body(&mut root, "");
        root.task_list = plan;
        root.set_task_list_version_meta("2");
        root.add_message(Message::assistant("prior", None));
        body(&mut root, "");
        root.add_message(Message::user("follow-up"));
        let sent = body(&mut root, "");
        let events = tasks(&root);
        assert_eq!(events.len(), if anchored { 1 } else { 2 });
        let latest = events.last().unwrap();
        assert!(latest.anchor_message_id.is_some());
        assert!(position(&sent, &root.messages[2].id) < position(&sent, &latest.id));
        assert!(position(&sent, &latest.id) < position(&sent, &root.messages[3].id));
        if !anchored {
            assert!(position(&sent, &events[0].id) < position(&sent, &root.messages[1].id));
        }
    }
}
