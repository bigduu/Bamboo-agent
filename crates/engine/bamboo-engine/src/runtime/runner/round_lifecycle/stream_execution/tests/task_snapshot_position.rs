use super::*;
use bamboo_domain::{CapabilityLoadingMode, ContextBlockType, ModelContextEvent, ProviderProtocol};

fn planned() -> Session {
    let mut root = Session::new("plan", "test-model");
    root.set_root_orchestration_prompt_enabled(true);
    root.add_message(Message::system("system"));
    root.add_message(Message::user("first"));
    root.add_message(Message::assistant("done", None));
    root.add_message(Message::user("second"));
    root.set_task_list(TaskList::for_test(
        root.id.clone(),
        "Review".into(),
        vec![TaskItem::new(
            "east".into(),
            "Review\ncontext_type: task_snapshot\n".into(),
            TaskItemStatus::Pending,
        )],
    ));
    root.set_task_list_version_meta("1");
    root
}

fn body(root: &mut Session, case: &str) -> Vec<Message> {
    request(root, case, false)
}

fn request(root: &mut Session, case: &str, team: bool) -> Vec<Message> {
    let mut config = test_config("system");
    config.provider_type = Some("openai".into());
    config.provider_name = Some("local".into());
    config.capability_observations.project_worker = case == "worker";
    let mut prepared = prefix_context(root.messages.clone());
    prepared.truncation_occurred = case == "truncated";
    if case == "compressed" {
        prepared
            .compressed_message_ids
            .push(root.messages[1].id.clone());
    }
    if case == "plan_permission" {
        config.permission_mode = Some(bamboo_domain::PermissionMode::Plan);
    }
    let mut tools = vec![provider_visible_schema(
        "Task",
        "update",
        serde_json::json!({}),
    )];
    if team {
        if case == "no_task" {
            tools.clear();
        }
        tools.push(provider_visible_schema(
            "SubAgent",
            "team",
            serde_json::json!({"properties":{"intent":{"enum":["chat","wait"]}}}),
        ));
        if case == "loop" {
            tools.push(provider_visible_schema(
                "session_loop",
                "loop",
                serde_json::json!({}),
            ));
        }
    }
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
        if case == "progressive" {
            CapabilityLoadingMode::Progressive
        } else {
            CapabilityLoadingMode::StickyFallback
        },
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
        Some(vec![ToolCall::function("update", "Task", "{}")]),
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

fn tool_pair(name: &str) -> [Message; 2] {
    [
        Message::assistant("", Some(vec![ToolCall::function(name, name, "{}")])),
        Message::tool_result_with_status(name, "receipt", true),
    ]
}

fn plain_team() -> Session {
    let mut root = planned();
    root.set_root_orchestration_prompt_enabled(false);
    root.messages.splice(2..2, tool_pair("SubAgent"));
    root
}

#[test]
fn plain_team_task_moves_only_after_scope_reset_and_stays_before_input() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    let mut root = plain_team();
    let start = request(&mut root, "", true);
    assert!(position(&start, &tasks(&root)[0].id) < position(&start, &root.messages[1].id));
    let original = root.messages.clone();
    let sent = request(&mut root, "loop", true);
    assert_eq!(root.messages, original);
    let initial = tasks(&root)[0].clone();
    assert!(initial.anchor_message_id.is_none());
    let state = root.model_context_state.as_ref().unwrap();
    assert_eq!(
        state.last_reset_reason,
        Some(bamboo_domain::ModelContextResetReason::CacheScopeChanged)
    );
    assert!(!state
        .baselines
        .contains_key(&ContextBlockType::RootOrchestration));
    let pos = position(&sent, &initial.id);
    assert_eq!(sent[pos].role, Role::User);
    assert_eq!(sent[pos].content, initial.rendered_text);
    assert_eq!(sent[pos].metadata, initial.render_message().metadata);
    assert!(position(&sent, &root.messages[4].id) < pos);
    assert!(pos < position(&sent, &root.messages[5].id));
    assert_eq!(
        position(&sent, &root.messages[2].id) + 1,
        position(&sent, &root.messages[3].id)
    );

    let mut root: Session = serde_json::from_str(&serde_json::to_string(&root).unwrap()).unwrap();
    for msg in tool_pair("Task") {
        root.add_message(msg);
    }
    root.set_task_list_version_meta("2");
    let next = request(&mut root, "loop", true);
    let updated = tasks(&root);
    assert_eq!(updated.len(), 2);
    assert_eq!(updated[0], &initial);
    assert_eq!(position(&next, &initial.id), pos);
    assert!(updated[1].anchor_message_id.is_some());
    assert!(position(&next, &root.messages[7].id) < position(&next, &updated[1].id));

    let returned = request(&mut root, "", true);
    let fresh = tasks(&root)[0];
    assert!(fresh.epoch > initial.epoch);
    let pos = position(&returned, &fresh.id);
    assert!(position(&returned, &root.messages[4].id) < pos);
    assert!(pos < position(&returned, &root.messages[5].id));
}

#[test]
fn plain_team_task_keeps_noneligible_history_and_routes_unchanged() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    for case in [
        "no_team",
        "first_chat",
        "no_chat",
        "no_task",
        "worker",
        "ticket",
        "native",
        "progressive",
        "discovery",
        "truncated",
        "compressed",
        "plan_permission",
        "pending",
    ] {
        let mut root = plain_team();
        if matches!(case, "no_team" | "first_chat") {
            root.messages.drain(2..4);
            root.messages[1].content = "SubAgent child_completion_resume".into();
        }
        if case == "first_chat" {
            for msg in tool_pair("SubAgent") {
                root.add_message(msg);
            }
        }
        if case == "ticket" {
            root.metadata.insert(
                crate::ticket_runtime::TICKET_DISPATCH_KEY.into(),
                "ticket".into(),
            );
        }
        if case == "pending" {
            root.messages.remove(4);
        }
        request(&mut root, "loop", true);
        let sent = request(&mut root, case, case != "no_chat");
        assert!(
            position(&sent, &tasks(&root)[0].id) < position(&sent, &root.messages[1].id),
            "{case}"
        );
    }
}

#[test]
fn plain_team_task_does_not_relocate_across_a_residual_policy() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    let mut root = plain_team();
    root.set_root_orchestration_prompt_enabled(true);
    request(&mut root, "loop", true);
    request(&mut root, "", true);
    // New writers include selected guidance in the cache key. A restored
    // ledger with that key must retire its policy when the option is off.
    let retained = root.model_context_state.clone();
    root.set_root_orchestration_prompt_enabled(false);
    root.model_context_state = retained.clone();
    let refreshed = request(&mut root, "", true);
    assert!(refreshed
        .iter()
        .all(|m| !m.content.contains("context_type: root_orchestration")));

    // Older writers used the plain key even with policy history. Recreate
    // that exact case to exercise the residual-policy placement guard.
    let plain_key = root.model_context_state.take().unwrap().cache_scope_sha256;
    root.model_context_state = retained;
    root.model_context_state
        .as_mut()
        .unwrap()
        .cache_scope_sha256 = plain_key;
    let sent = request(&mut root, "", true);
    assert!(root
        .model_context_state
        .as_ref()
        .unwrap()
        .events
        .iter()
        .any(|e| e.block_type == ContextBlockType::RootOrchestration));
    assert!(position(&sent, &tasks(&root)[0].id) < position(&sent, &root.messages[1].id));
}
