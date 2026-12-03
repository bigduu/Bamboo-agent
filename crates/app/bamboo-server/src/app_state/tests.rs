use super::{AppState, UnconfiguredProvider, DEFAULT_BASE_PROMPT};
use crate::tools::ToolSurface;
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::{FunctionCall, ToolCall, ToolError};
use bamboo_agent_core::{Session, ToolExecutionContext};
use bamboo_domain::{AgentRuntimeState, AgentStatusState};
use bamboo_llm::{Config, LLMProvider};
use bamboo_metrics::{MetricsStorage, SessionStatus, SqliteMetricsStorage};
use bamboo_plugin_protocol::InMemoryToolEventRecorder;
use bamboo_storage::SessionStoreV2;
use bamboo_tools::permission::config::{PermissionConfig, PermissionRule, PermissionType};
use bamboo_tools::permission::storage::PermissionStorage;
use serde_json::json;
use std::sync::Arc;

fn make_tool_call(name: &str, args: serde_json::Value) -> ToolCall {
    ToolCall {
        id: format!("call_{name}"),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: name.to_string(),
            arguments: args.to_string(),
        },
    }
}

async fn persist_assigned_project_session(state: &AppState, session_id: &str) {
    let project = state
        .project_store
        .create(format!("Memory test {session_id}"), None)
        .expect("memory test Project should be created");
    let mut session = Session::new(session_id, "test-model");
    session.set_project_id_meta(project.id.to_string());
    state
        .storage
        .save_session(&session)
        .await
        .expect("assigned memory test session should be saved");
    state
        .session_store
        .save_session(&session)
        .await
        .expect("assigned memory test session should be indexed");
}

#[test]
fn default_base_prompt_does_not_unconditionally_require_conclusion_with_options() {
    let normalized = DEFAULT_BASE_PROMPT.to_ascii_lowercase();
    assert!(!normalized.contains("before ending a task, always call conclusion_with_options"));
    assert!(!normalized.contains("do not ask final confirmation in plain assistant text"));
}
#[test]
fn default_base_prompt_prefers_using_injected_context_before_reasking() {
    assert!(DEFAULT_BASE_PROMPT.contains("Use injected workspace and environment context"));
    assert!(DEFAULT_BASE_PROMPT.contains("Prefer a minimal verifiable attempt first"));
    assert!(DEFAULT_BASE_PROMPT.contains("before asking for missing information"));
}

#[tokio::test]
async fn test_app_state_creation() {
    let temp_dir = tempfile::tempdir().unwrap();
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    // Verify basic fields
    assert!(state.sessions.is_empty());
    assert!(state.config_facade.is_some());
    assert!(bamboo_config::section_layout_is_active(temp_dir.path()).unwrap());
}

#[tokio::test]
async fn final_host_owner_releases_child_dispatch_while_executor_stays_live() {
    for graceful in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let host = Arc::new(AppState::new(home.path().to_owned()).await.unwrap());
        let client = host.clone();
        let shutdown = host.mcp_proxy_shutdown.clone();
        let coordinator = Arc::downgrade(&host.child_completion_coordinator);
        let scheduler = Arc::downgrade(&host.spawn_scheduler);
        let runner = Arc::downgrade(&host.external_child_runner);
        drop(host);
        assert!(!shutdown.is_cancelled());
        assert!(Arc::ptr_eq(
            &scheduler.upgrade().unwrap(),
            &client.spawn_scheduler
        ));

        if graceful {
            client.shutdown().await;
        }
        drop(client);
        assert!(shutdown.is_cancelled());
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while coordinator.strong_count() != 0
                || scheduler.strong_count() != 0
                || runner.strong_count() != 0
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("idle Child dispatch retained its Host after the final client dropped");
    }
}

#[tokio::test]
async fn child_inbox_reservation_keeps_its_scheduler_across_final_host_drop() {
    use bamboo_domain::session::runtime_state::SuspensionState;
    use bamboo_domain::{SessionActivationPolicy, SessionMessageEnvelope};
    use bamboo_engine::{SessionActivationReserveOutcome, SessionActivationSpawner};

    for begin_before_drop in [true, false] {
        let home = tempfile::tempdir().unwrap();
        let host = AppState::new(home.path().to_owned()).await.unwrap();
        let parent = Session::new("activation-parent", "model");
        let mut child = Session::new_child_of("activation-child", &parent, "model", "Child");
        let mut suspended = AgentRuntimeState::new("previous-run");
        suspended.status = AgentStatusState::Suspended;
        suspended.suspension = Some(SuspensionState {
            reason: "paused".into(),
            suspended_at: chrono::Utc::now(),
            resumable: true,
            hook_point: None,
        });
        child.agent_runtime_state = Some(suspended.clone());
        child
            .metadata
            .insert("runtime.suspend_reason".into(), "paused".into());
        let store = host.storage.clone();
        store.save_session(&parent).await.unwrap();
        store.save_session(&child).await.unwrap();
        let guard = host.persistence.acquire_lock(&child.id).await;
        let receipt = host
            .session_inbox
            .deliver_with_activation_intent(
                &SessionMessageEnvelope::user_input(&child.id, "Continue the task"),
                SessionActivationPolicy::RespectSpecificWait,
                None,
            )
            .await
            .unwrap();
        let coordinator = host.child_completion_coordinator.clone();
        let scheduler = Arc::downgrade(&host.spawn_scheduler);
        let reservation = coordinator.reserve_activation(&child.id, receipt.generation);
        tokio::pin!(reservation);
        if begin_before_drop {
            assert!(futures::poll!(&mut reservation).is_pending());
        }
        drop(host);
        drop(guard);

        let outcome = reservation.await;
        let saved = store.load_session(&child.id).await.unwrap().unwrap();
        if begin_before_drop {
            assert!(
                matches!(outcome, Ok(SessionActivationReserveOutcome::Reserved(_))),
                "{outcome:?}"
            );
            assert!(scheduler.upgrade().is_some());
            assert_eq!(
                saved.agent_runtime_state.as_ref().unwrap().status,
                AgentStatusState::Idle
            );
        } else {
            assert!(outcome
                .unwrap_err()
                .to_string()
                .contains("child spawn scheduler"));
            assert_eq!(saved.agent_runtime_state.as_ref(), Some(&suspended));
            assert_eq!(
                saved
                    .metadata
                    .get("runtime.suspend_reason")
                    .map(String::as_str),
                Some("paused")
            );
        }
    }
}

#[tokio::test]
async fn injected_tool_event_publishers_are_isolated_between_app_states() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let recorder_a = Arc::new(InMemoryToolEventRecorder::new(4).unwrap());
    let recorder_b = Arc::new(InMemoryToolEventRecorder::new(4).unwrap());
    let provider: Arc<dyn LLMProvider> = Arc::new(UnconfiguredProvider {
        message: "test provider is intentionally unconfigured".to_string(),
    });
    let state_a = AppState::new_with_provider_and_tool_event_publisher(
        dir_a.path().to_path_buf(),
        Config::default(),
        provider.clone(),
        recorder_a.clone(),
    )
    .await
    .unwrap();
    let state_b = AppState::new_with_provider_and_tool_event_publisher(
        dir_b.path().to_path_buf(),
        Config::default(),
        provider,
        recorder_b.clone(),
    )
    .await
    .unwrap();

    let file_a = dir_a.path().join("state-a.txt");
    let call_a = make_tool_call("Write", json!({"file_path": file_a, "content": "state-a"}));
    let result_a = state_a
        .tools_for(ToolSurface::Base)
        .execute_with_context(
            &call_a,
            ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("state-a-session"),
                root_session_id: Some("state-a-root-session"),
                tool_call_id: &call_a.id,
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .unwrap();
    assert!(result_a.success);
    assert_eq!(tokio::fs::read_to_string(file_a).await.unwrap(), "state-a");
    assert_eq!(recorder_a.try_snapshot().unwrap().len(), 1);
    assert!(recorder_b.try_snapshot().unwrap().is_empty());

    let file_b = dir_b.path().join("state-b.txt");
    let call_b = make_tool_call("Write", json!({"file_path": file_b, "content": "state-b"}));
    let result_b = state_b
        .tools_for(ToolSurface::Base)
        .execute_with_context(
            &call_b,
            ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("state-b-session"),
                root_session_id: Some("state-b-root-session"),
                tool_call_id: &call_b.id,
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .unwrap();
    assert!(result_b.success);
    assert_eq!(tokio::fs::read_to_string(file_b).await.unwrap(), "state-b");

    let events_a = recorder_a.try_snapshot().unwrap();
    let events_b = recorder_b.try_snapshot().unwrap();
    assert_eq!(events_a.len(), 1, "state B must not publish into state A");
    assert_eq!(
        events_b.len(),
        1,
        "state B must publish into its own recorder"
    );
    assert_eq!(events_a[0].context.session_id, "state-a-session");
    assert_eq!(events_a[0].context.root_session_id, "state-a-root-session");
    assert_eq!(events_b[0].context.session_id, "state-b-session");
    assert_eq!(events_b[0].context.root_session_id, "state-b-root-session");
}

#[tokio::test]
async fn app_state_creation_reconciles_stale_running_metrics_from_durable_sessions() {
    let temp_dir = tempfile::tempdir().unwrap();
    let data_dir = temp_dir.path().to_path_buf();

    let session_store = SessionStoreV2::new(data_dir.clone())
        .await
        .expect("session store should initialize");
    let mut session = Session::new("startup-stale-session", "test-model");
    let mut runtime_state = AgentRuntimeState::new("run-startup-stale");
    runtime_state.status = AgentStatusState::Suspended;
    session.agent_runtime_state = Some(runtime_state);
    session.metadata.insert(
        "runtime.suspend_reason".to_string(),
        "waiting_for_children".to_string(),
    );
    session_store
        .save_session(&session)
        .await
        .expect("session should save");

    let metrics_storage = SqliteMetricsStorage::new(data_dir.join("metrics.db"));
    metrics_storage
        .init()
        .await
        .expect("metrics storage should initialize");
    metrics_storage
        .upsert_session_start("startup-stale-session", "test-model", session.created_at)
        .await
        .expect("session start metrics should save");

    let state = AppState::new(data_dir)
        .await
        .expect("app state should initialize");

    let sessions = state
        .metrics_service
        .sessions(Default::default())
        .await
        .expect("sessions query should succeed");
    let session_metrics = sessions
        .iter()
        .find(|entry| entry.session_id == "startup-stale-session")
        .expect("startup-stale-session metrics should exist");
    assert_eq!(session_metrics.status, SessionStatus::AwaitingResponse);
    assert!(session_metrics.completed_at.is_some());

    let summary = state
        .metrics_service
        .summary(None, None)
        .await
        .expect("summary query should succeed");
    assert_eq!(summary.active_sessions, 0);
    assert_eq!(summary.awaiting_response_sessions, 1);
    assert_eq!(summary.completed_sessions, 0);
}

#[tokio::test]
async fn root_tools_include_server_overlays_and_memory() {
    let temp_dir = tempfile::tempdir().unwrap();
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");
    let names: std::collections::HashSet<String> = state
        .get_all_tool_schemas()
        .into_iter()
        .map(|schema| schema.function.name)
        .collect();

    assert!(names.contains("Task"));
    assert!(names.contains("SubAgent"));
    assert!(names.contains("archive_context"));
    assert!(names.contains("scheduler"));
    assert!(names.contains("session_history"));
    assert!(names.contains("session_history_current"));
    assert!(names.contains("session_control"));
    assert!(names.contains("memory"));
    assert!(names.contains("load_skill"));
    assert!(names.contains("read_skill_resource"));
    assert!(names.contains("memory"));
    assert!(!names.contains("session_note"));
    assert!(names.contains("ViewImage"));
    for retired in [
        "Plan",
        "EnterPlanMode",
        "js_repl",
        "NotebookEdit",
        "SlashCommand",
        "WebSearch",
        "conclusion_with_options",
    ] {
        assert!(
            !names.contains(retired),
            "retired tool {retired} leaked into the root catalog"
        );
    }
    let root = state.tools_for(ToolSurface::Root);
    for stale_name in ["Plan", "default::Plan"] {
        let call = make_tool_call(stale_name, json!({"task": "Prepare a plan"}));
        let result = root.execute(&call).await;
        assert!(matches!(result, Err(ToolError::NotFound(_))), "{result:?}");
    }

    let history = state
        .tools_for(ToolSurface::Root)
        .list_tools()
        .into_iter()
        .find(|schema| schema.function.name == "session_history")
        .expect("Root history schema");
    let actions = history.function.parameters["properties"]["action"]["enum"]
        .as_array()
        .expect("Root history actions");
    assert!(actions.contains(&json!("search_current")));
    assert!(actions.contains(&json!("read_current")));
    assert!(actions.contains(&json!("read_around")));
    assert!(actions.contains(&json!("list")));
    assert!(actions.contains(&json!("read_messages")));

    let current_history = state
        .tools_for(ToolSurface::Root)
        .list_tools()
        .into_iter()
        .find(|schema| schema.function.name == "session_history_current")
        .expect("Root current-history schema");
    assert_eq!(
        current_history.function.parameters["properties"]["action"]["enum"],
        json!([
            "search_current",
            "read_current",
            "read_around",
            "read_slice"
        ])
    );
    assert!(current_history.function.parameters["properties"]
        .get("session_id")
        .is_none());
}

#[tokio::test]
async fn root_catalog_keeps_only_current_history_in_the_core_functions() {
    let temp_dir = tempfile::tempdir().unwrap();
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    // Work and loop definitions stay resident for filtering at provider
    // dispatch. Registration does not grant the execution's scope.
    assert!(state.tickets.service().is_err());
    let full = state.get_all_tool_schemas();
    let core_names = full
        .iter()
        .filter_map(|schema| {
            bamboo_domain::ClassifiedToolIdentity::from_schema_name(&schema.function.name)
        })
        .filter(|identity| identity.loading_class() == bamboo_domain::CapabilityLoadingClass::Core)
        .map(|identity| identity.execution_name().to_string())
        .collect::<std::collections::BTreeSet<_>>();

    assert_eq!(
        core_names,
        std::collections::BTreeSet::from([
            "exec_command".to_string(),
            "write_stdin".to_string(),
            "Edit".to_string(),
            "Grep".to_string(),
            "Read".to_string(),
            "ViewImage".to_string(),
            "Write".to_string(),
            "session_history_current".to_string(),
            "session_loop".to_string(),
            "schedule_loop_wakeup".to_string(),
            "project_manager_work".to_string(),
            "work_overview".to_string(),
            "work_search".to_string(),
            "work_inspect".to_string(),
            "work_changes".to_string(),
            "work_update".to_string(),
            "work_dispatch".to_string(),
            #[cfg(unix)]
            "work_review".to_string(),
        ])
    );
    let broad_history = bamboo_domain::ClassifiedToolIdentity::from_schema_name("session_history")
        .expect("broad history identity");
    assert_eq!(
        broad_history.loading_class(),
        bamboo_domain::CapabilityLoadingClass::Deferred
    );
    assert_eq!(
        bamboo_domain::DISCOVERY_CONTROL_GATEWAY.logical_name(),
        "discover"
    );
    assert!(bamboo_domain::DISCOVERY_CONTROL_GATEWAY.is_initially_visible());
}

#[tokio::test]
async fn shared_base_history_keeps_host_scopes_separate_from_current_history() {
    let temp_dir = tempfile::tempdir().unwrap();
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");
    let tools = state.tools_for(ToolSurface::Child).list_tools();
    let names = tools
        .iter()
        .map(|schema| schema.function.name.clone())
        .collect::<std::collections::HashSet<_>>();

    assert!(!names.contains("scheduler"));
    assert!(!names.contains("sub_session_manager"));
    assert!(names.contains("archive_context"));
    assert!(names.contains("session_history"));
    assert!(names.contains("session_history_current"));
    assert!(names.contains("spawn_session"));
    assert!(!names.contains("session_control"));
    assert!(names.contains("memory"));
    assert!(names.contains("load_skill"));
    assert!(names.contains("read_skill_resource"));
    assert!(names.contains("memory"));
    assert!(!names.contains("session_note"));

    let history = tools
        .iter()
        .find(|schema| schema.function.name == "session_history")
        .expect("Child history schema");
    let actions = history.function.parameters["properties"]["action"]["enum"]
        .as_array()
        .unwrap();
    for action in [
        "search_current",
        "read_current",
        "read_around",
        "list",
        "inspect",
    ] {
        assert!(actions.contains(&json!(action)));
    }
    assert!(!actions.contains(&json!("search")));
    let base_history = state
        .tools_for(ToolSurface::Base)
        .list_tools()
        .into_iter()
        .find(|schema| schema.function.name == "session_history")
        .expect("Base history schema");
    assert_eq!(
        base_history.function.parameters, history.function.parameters,
        "Base and its Child surface keep the same real Host-routed schema"
    );
    let child_current_history = tools
        .iter()
        .find(|schema| schema.function.name == "session_history_current")
        .expect("Child current-history schema");
    assert_eq!(
        child_current_history.function.parameters["properties"]["action"]["enum"],
        json!([
            "search_current",
            "read_current",
            "read_around",
            "read_slice"
        ])
    );
    assert!(child_current_history.function.parameters["properties"]
        .get("session_id")
        .is_none());
    let base_current_history = state
        .tools_for(ToolSurface::Base)
        .list_tools()
        .into_iter()
        .find(|schema| schema.function.name == "session_history_current")
        .expect("Base current-history schema");
    assert_eq!(
        base_current_history.function.parameters,
        child_current_history.function.parameters
    );
    let mut child_session = Session::new("child-history-surface", "test-model");
    child_session.add_message(bamboo_agent_core::Message::user(
        "CHILD-SELF-HISTORY-SENTINEL",
    ));
    child_session.add_message(bamboo_agent_core::Message::assistant(
        "Stored answer from the prior turn",
        None,
    ));
    child_session.add_message(bamboo_agent_core::Message::user(
        "Search the prior turn now",
    ));
    state
        .session_store
        .save_session(&child_session)
        .await
        .unwrap();
    let search_call = make_tool_call(
        "session_history_current",
        json!({"action": "search_current", "query": "CHILD-SELF-HISTORY-SENTINEL"}),
    );
    let mut context = ToolExecutionContext::none(&search_call.id);
    context.session_id = Some(&child_session.id);
    let result = state
        .tools_for(ToolSurface::Child)
        .execute_with_context(&search_call, context)
        .await
        .expect("Child self-history search succeeds");
    let result: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(result["session_id"], child_session.id);
    assert_eq!(result["match_count"], 1);

    let list_call = make_tool_call("session_history_current", json!({"action": "list"}));
    let mut context = ToolExecutionContext::none(&list_call.id);
    context.session_id = Some(&child_session.id);
    assert!(matches!(
        state
            .tools_for(ToolSurface::Child)
            .execute_with_context(&list_call, context)
            .await,
        Err(ToolError::InvalidArguments(message)) if message.contains("only permits")
    ));

    let legacy_search_call = make_tool_call(
        "session_history",
        json!({"action": "search_current", "query": "CHILD-SELF-HISTORY-SENTINEL"}),
    );
    let mut context = ToolExecutionContext::none(&legacy_search_call.id);
    context.session_id = Some(&child_session.id);
    assert!(
        bamboo_agent_core::tools::with_executing_session_caller(
            Some(Arc::new(bamboo_domain::SessionCallerReference::from(
                &child_session
            ))),
            state
                .tools_for(ToolSurface::Child)
                .execute_with_context(&legacy_search_call, context),
        )
        .await
        .expect("routed history retains filtered self reads")
        .success
    );
    let list = make_tool_call("session_history", json!({"action":"list"}));
    let mut context = ToolExecutionContext::none(&list.id);
    context.session_id = Some(&child_session.id);
    let error = bamboo_agent_core::tools::with_executing_session_caller(
        Some(Arc::new(bamboo_domain::SessionCallerReference::from(
            &child_session,
        ))),
        state
            .tools_for(ToolSurface::Child)
            .execute_with_context(&list, context),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("scope_required"),
        "schema presence is no grant"
    );
}

#[tokio::test]
async fn current_history_survives_app_state_restart_with_archived_messages() {
    let temp_dir = tempfile::tempdir().unwrap();
    let data_dir = temp_dir.path().to_path_buf();
    let session_id = "restart-current-history";

    {
        let state = AppState::new(data_dir.clone())
            .await
            .expect("initial app state should initialize");
        let mut session = Session::new(session_id, "test-model");
        let mut archived_user = bamboo_agent_core::Message::user(
            "ARCHIVED-CURRENT-HISTORY-SENTINEL exact prior decision",
        );
        archived_user.compressed = true;
        let mut archived_assistant = bamboo_agent_core::Message::assistant(
            "The exact archived decision remains authoritative",
            None,
        );
        archived_assistant.compressed = true;
        session.add_message(archived_user);
        session.add_message(archived_assistant);
        session.add_message(bamboo_agent_core::Message::user(
            "Recover the earlier exact decision",
        ));
        state
            .session_store
            .save_session(&session)
            .await
            .expect("archived Session should persist");
        state.session_store.flush_search_index().await;
    }

    let restarted = AppState::new(data_dir)
        .await
        .expect("restarted app state should initialize");
    for surface in [ToolSurface::Base, ToolSurface::Child, ToolSurface::Root] {
        let schema = restarted
            .tools_for(surface)
            .list_tools()
            .into_iter()
            .find(|schema| schema.function.name == "session_history_current")
            .unwrap_or_else(|| panic!("{surface:?} must retain current history after restart"));
        let identity =
            bamboo_domain::ClassifiedToolIdentity::from_schema_name(&schema.function.name)
                .expect("registered current-history identity");
        assert_eq!(
            identity.loading_class(),
            bamboo_domain::CapabilityLoadingClass::Core
        );
        assert_eq!(
            schema.function.parameters["properties"]["action"]["enum"],
            json!([
                "search_current",
                "read_current",
                "read_around",
                "read_slice"
            ])
        );
    }

    let search_call = make_tool_call(
        "session_history_current",
        json!({
            "action": "search_current",
            "query": "ARCHIVED-CURRENT-HISTORY-SENTINEL"
        }),
    );
    let mut context = ToolExecutionContext::none(&search_call.id);
    context.session_id = Some(session_id);
    let result = restarted
        .tools_for(ToolSurface::Root)
        .execute_with_context(&search_call, context)
        .await
        .expect("restarted exact current-history search should succeed");
    let result: serde_json::Value = serde_json::from_str(&result.result).unwrap();
    assert_eq!(result["match_count"], 1);
    assert_eq!(result["matches"][0]["compressed"], true);

    let override_call = make_tool_call(
        "session_history_current",
        json!({
            "action": "search_current",
            "query": "sentinel",
            "session_id": "another-session"
        }),
    );
    let mut context = ToolExecutionContext::none(&override_call.id);
    context.session_id = Some(session_id);
    assert!(matches!(
        restarted
            .tools_for(ToolSurface::Root)
            .execute_with_context(&override_call, context)
            .await,
        Err(ToolError::InvalidArguments(message)) if message.contains("only accepts")
    ));
}

#[tokio::test]
async fn overlay_tools_require_session_context() {
    let temp_dir = tempfile::tempdir().unwrap();
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    let schedule_result = state
        .tools_for(ToolSurface::Root)
        .execute(&make_tool_call("scheduler", json!({ "action": "list" })))
        .await;
    assert!(matches!(
        schedule_result,
        Err(ToolError::Execution(msg)) if msg.contains("session_id")
    ));

    let inspector_result = state
        .tools_for(ToolSurface::Root)
        .execute(&make_tool_call(
            "session_history",
            json!({ "action": "list" }),
        ))
        .await;
    assert!(matches!(
        inspector_result,
        Err(ToolError::Execution(msg)) if msg.contains("session_id")
    ));

    let current_history_result = state
        .tools_for(ToolSurface::Root)
        .execute(&make_tool_call(
            "session_history_current",
            json!({ "action": "read_current" }),
        ))
        .await;
    assert!(matches!(
        current_history_result,
        Err(ToolError::Execution(msg)) if msg.contains("session_history_current") && msg.contains("session_id")
    ));

    let memory_result = state
        .tools_for(ToolSurface::Root)
        .execute(&make_tool_call(
            "memory",
            json!({ "action": "inspect", "scope": "global" }),
        ))
        .await;
    assert!(matches!(
        memory_result,
        Err(ToolError::Execution(msg)) if msg.contains("session_id")
    ));

    let sub_agent_result = state
        .tools_for(ToolSurface::Root)
        .execute(&make_tool_call("SubAgent", json!({ "intent": "inspect" })))
        .await;
    assert!(matches!(
        sub_agent_result,
        Err(ToolError::Execution(msg)) if msg.contains("current session")
    ));
}

#[tokio::test]
async fn memory_tool_merge_action_updates_existing_project_memory() {
    let temp_dir = tempfile::tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    bamboo_tools::tools::workspace_state::ensure_session_workspace(
        "session-merge",
        Some(temp_dir.path().to_path_buf()),
    );
    persist_assigned_project_session(&state, "session-merge").await;

    let write_target = make_tool_call(
        "memory",
        json!({
            "action": "write",
            "scope": "project",
            "type": "project",
            "title": "Release freeze begins next week",
            "content": "Merge freeze begins on Tuesday.",
            "tags": ["release"]
        }),
    );
    let target_result = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &write_target,
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-merge"),
                root_session_id: None,
                tool_call_id: "tool-call-write-target",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("write target should succeed");
    let target_json: serde_json::Value = serde_json::from_str(&target_result.result).unwrap();
    let target_id = target_json["memory"]["id"].as_str().unwrap().to_string();

    let write_source = make_tool_call(
        "memory",
        json!({
            "action": "write",
            "scope": "project",
            "type": "project",
            "title": "Mobile release note",
            "content": "Stakeholders confirmed freeze applies to mobile release cut.",
            "tags": ["mobile"]
        }),
    );
    let source_result = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &write_source,
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-merge"),
                root_session_id: None,
                tool_call_id: "tool-call-write-source",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("write source should succeed");
    let source_json: serde_json::Value = serde_json::from_str(&source_result.result).unwrap();
    let source_id = source_json["memory"]["id"].as_str().unwrap().to_string();

    let merge_call = make_tool_call(
        "memory",
        json!({
            "action": "merge",
            "id": target_id,
            "content": "Additional confirmation from a later session.",
            "tags": ["confirmed"],
            "source_memory_ids": [source_id]
        }),
    );
    let merge_result = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &merge_call,
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-merge"),
                root_session_id: None,
                tool_call_id: "tool-call-merge",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("merge should succeed");
    let merge_json: serde_json::Value = serde_json::from_str(&merge_result.result).unwrap();
    assert_eq!(merge_json["action"], "merge");
    assert_eq!(merge_json["data"]["appended"], true);
    assert_eq!(
        merge_json["data"]["superseded_ids"][0],
        source_json["memory"]["id"]
    );
}

#[tokio::test]
async fn memory_tool_write_merges_near_identical_restatement_when_enabled() {
    let temp_dir = tempfile::tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    bamboo_tools::tools::workspace_state::ensure_session_workspace(
        "session-heuristic-merge",
        Some(temp_dir.path().to_path_buf()),
    );
    persist_assigned_project_session(&state, "session-heuristic-merge").await;

    let original = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "write",
                    "scope": "project",
                    "type": "project",
                    "title": "Prod deploy uses blue-green with a 10 minute soak",
                    "content": "Production deploys use a blue-green strategy with a ten minute soak window.",
                    "tags": ["deploy"],
                    "options": { "allow_merge_if_similar": false }
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-heuristic-merge"),
                root_session_id: None,
                tool_call_id: "tool-call-write-heuristic-original",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("original write should succeed");
    let original_json: serde_json::Value = serde_json::from_str(&original.result).unwrap();
    let original_id = original_json["memory"]["id"].as_str().unwrap().to_string();

    let merged = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "write",
                    "scope": "project",
                    "type": "project",
                    "title": "Prod deploy uses blue-green with a 10 minute soak window",
                    "content": "Production deploy uses blue-green with a 10 minute soak before cutover.",
                    "tags": ["deploy"],
                    "options": { "allow_merge_if_similar": true }
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-heuristic-merge"),
                root_session_id: None,
                tool_call_id: "tool-call-write-heuristic-merge",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("heuristic merge write should succeed");
    let merged_json: serde_json::Value = serde_json::from_str(&merged.result).unwrap();
    let merged_id = merged_json["memory"]["id"].as_str().unwrap().to_string();
    assert_eq!(merged_id, original_id);

    let inspect = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "inspect",
                    "scope": "project"
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-heuristic-merge"),
                root_session_id: None,
                tool_call_id: "tool-call-inspect-heuristic-merge",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("inspect should succeed");
    let inspect_json: serde_json::Value = serde_json::from_str(&inspect.result).unwrap();
    assert_eq!(inspect_json["data"]["total_memories"], 1);
}

#[tokio::test]
async fn memory_tool_merge_mode_contradict_marks_memory_contradicted() {
    let temp_dir = tempfile::tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    bamboo_tools::tools::workspace_state::ensure_session_workspace(
        "session-contradict",
        Some(temp_dir.path().to_path_buf()),
    );
    persist_assigned_project_session(&state, "session-contradict").await;

    let target = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "write",
                    "scope": "project",
                    "type": "project",
                    "title": "Release freeze begins next week",
                    "content": "Freeze begins on Tuesday."
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-contradict"),
                root_session_id: None,
                tool_call_id: "tool-call-write-contradict-target",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("write target should succeed");
    let target_json: serde_json::Value = serde_json::from_str(&target.result).unwrap();
    let target_id = target_json["memory"]["id"].as_str().unwrap().to_string();

    let source = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "write",
                    "scope": "project",
                    "type": "project",
                    "title": "Updated release note",
                    "content": "Freeze is postponed."
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-contradict"),
                root_session_id: None,
                tool_call_id: "tool-call-write-contradict-source",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("write source should succeed");
    let source_json: serde_json::Value = serde_json::from_str(&source.result).unwrap();
    let source_id = source_json["memory"]["id"].as_str().unwrap().to_string();

    let contradict_result = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "merge",
                    "mode": "contradict",
                    "id": target_id,
                    "content": "newer info conflicts",
                    "reason": "newer release update conflicts",
                    "source_memory_ids": [source_id]
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-contradict"),
                root_session_id: None,
                tool_call_id: "tool-call-contradict",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("contradict should succeed");
    let contradict_json: serde_json::Value =
        serde_json::from_str(&contradict_result.result).unwrap();
    assert_eq!(contradict_json["action"], "merge");
    assert_eq!(contradict_json["mode"], "contradict");
    assert_eq!(contradict_json["data"]["changed"], true);
    assert_eq!(
        contradict_json["data"]["contradicted_ids"][0],
        source_json["memory"]["id"]
    );
}

#[tokio::test]
async fn memory_tool_batch_purge_archives_filtered_items() {
    let temp_dir = tempfile::tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    bamboo_tools::tools::workspace_state::ensure_session_workspace(
        "session-batch-purge",
        Some(temp_dir.path().to_path_buf()),
    );
    persist_assigned_project_session(&state, "session-batch-purge").await;

    let stale_write = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "write",
                    "scope": "project",
                    "type": "reference",
                    "title": "Old dashboard link",
                    "content": "Legacy dashboard."
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-batch-purge"),
                root_session_id: None,
                tool_call_id: "tool-call-write-stale",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("write stale memory should succeed");
    let stale_json: serde_json::Value = serde_json::from_str(&stale_write.result).unwrap();
    let stale_id = stale_json["memory"]["id"].as_str().unwrap().to_string();

    state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "purge",
                    "id": stale_id,
                    "mode": "stale",
                    "reason": "mark stale first"
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-batch-purge"),
                root_session_id: None,
                tool_call_id: "tool-call-mark-stale",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("mark stale should succeed");

    state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "write",
                    "scope": "project",
                    "type": "reference",
                    "title": "Current dashboard link",
                    "content": "Current dashboard."
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-batch-purge"),
                root_session_id: None,
                tool_call_id: "tool-call-write-active",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("write active memory should succeed");

    let batch_result = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "purge",
                    "scope": "project",
                    "mode": "archived",
                    "reason": "archive stale references",
                    "filters": {
                        "type": ["reference"],
                        "status": ["stale"]
                    }
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-batch-purge"),
                root_session_id: None,
                tool_call_id: "tool-call-batch-purge",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("batch purge should succeed");
    let batch_json: serde_json::Value = serde_json::from_str(&batch_result.result).unwrap();
    assert_eq!(batch_json["action"], "purge");
    assert_eq!(batch_json["data"]["matched_count"], 1);
}

#[tokio::test]
async fn app_state_session_note_and_prompt_share_the_injected_jiandu_store() {
    let temp_dir = tempfile::tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "session_replace",
                    "content": "Shared AppState Jiandu note"
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-note-injected-store"),
                root_session_id: None,
                tool_call_id: "tool-call-session-note-injected-store",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("memory session_replace should succeed");

    assert_eq!(
        state
            .memory_store
            .read_session_topic("session-note-injected-store", "default")
            .await
            .expect("read note from AppState store")
            .as_deref(),
        Some("Shared AppState Jiandu note")
    );
}

#[tokio::test]
async fn memory_tool_inspect_and_rebuild_expose_observability_fields() {
    let temp_dir = tempfile::tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");

    bamboo_tools::tools::workspace_state::ensure_session_workspace(
        "session-inspect",
        Some(temp_dir.path().to_path_buf()),
    );
    persist_assigned_project_session(&state, "session-inspect").await;

    state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "write",
                    "scope": "project",
                    "type": "reference",
                    "title": "Old dashboard link",
                    "content": "Legacy dashboard."
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-inspect"),
                root_session_id: None,
                tool_call_id: "tool-call-write-inspect",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("write memory should succeed");

    let inspect_result = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "inspect",
                    "scope": "project"
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-inspect"),
                root_session_id: None,
                tool_call_id: "tool-call-inspect",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("inspect should succeed");
    let inspect_json: serde_json::Value = serde_json::from_str(&inspect_result.result).unwrap();
    assert_eq!(inspect_json["action"], "inspect");
    assert!(inspect_json["data"]["index_files"].is_array());
    assert!(inspect_json["data"]["state_files"].is_array());
    assert!(inspect_json["data"]["stale_candidate_count"].is_number());
    assert!(inspect_json["data"]["last_reindex_at"].is_string());
    assert!(
        inspect_json["data"]["last_dream_at"].is_null(),
        "a cold Jiandu scope has no Dream snapshot until one is explicitly published"
    );

    let rebuild_result = state
        .tools_for(ToolSurface::Root)
        .execute_with_context(
            &make_tool_call(
                "memory",
                json!({
                    "action": "rebuild",
                    "scope": "project"
                }),
            ),
            bamboo_agent_core::tools::ToolExecutionContext {
                executing_supervisor: None,
                session_id: Some("session-inspect"),
                root_session_id: None,
                tool_call_id: "tool-call-rebuild",
                event_tx: None,
                available_tool_schemas: None,
                bypass_permissions: false,
                auto_approve_permissions: false,
                plan_read_only: false,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .expect("rebuild should succeed");
    let rebuild_json: serde_json::Value = serde_json::from_str(&rebuild_result.result).unwrap();
    assert_eq!(rebuild_json["action"], "rebuild");
    assert!(rebuild_json["data"]["index_files"].is_array());
    assert!(rebuild_json["data"]["state_files"].is_array());
    assert!(rebuild_json["data"]["stale_candidate_count"].is_number());
    assert!(rebuild_json["data"]["last_reindex_at"].is_string());
    assert!(
        rebuild_json["data"]["last_dream_at"].is_null(),
        "rebuilding canonical indexes must not synthesize a Dream snapshot"
    );
}

#[tokio::test]
async fn app_state_uses_persisted_permission_config_in_data_dir() {
    let temp_dir = tempfile::tempdir().unwrap();
    let storage = PermissionStorage::new(temp_dir.path());
    let config = PermissionConfig::new();
    config.set_enabled(true);
    config.add_rule(PermissionRule::new(PermissionType::WriteFile, "*", false));
    storage.save(&config).await.unwrap();

    let state = AppState::new(temp_dir.path().to_path_buf())
        .await
        .expect("app state should initialize");
    let target = temp_dir.path().join("blocked.txt");
    let call = make_tool_call(
        "Write",
        json!({
            "file_path": target,
            "content": "blocked"
        }),
    );

    let result = state.tools_for(ToolSurface::Root).execute(&call).await;
    assert!(matches!(result, Err(ToolError::Execution(_))));
    assert!(!target.exists());
}

// ── config-corruption recovery confirmation gate (#153) ────────────────────

mod config_recovery_gate {
    use super::AppState;
    use crate::{app_state::ConfigUpdateEffects, error::AppError};

    #[tokio::test]
    async fn update_config_refuses_while_recovery_is_pending_and_unconfirmed() {
        let temp_dir = tempfile::tempdir().unwrap();
        // A corrupt config.json (with no .bak) makes AppState::new's load fall
        // back to defaults AND set a pending, unconfirmed recovery status.
        std::fs::write(temp_dir.path().join("config.json"), "}}} broken").unwrap();

        let state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should still initialize (defaults + quarantine)");

        assert!(
            state.config.read().await.recovery_status().is_some(),
            "boot should have picked up the pending recovery from the corrupt config.json"
        );

        let result = state
            .update_config(
                |cfg| {
                    cfg.http_proxy = "http://should-not-be-applied".to_string();
                    Ok(())
                },
                ConfigUpdateEffects::default(),
            )
            .await;

        assert!(
            matches!(result, Err(AppError::ConfigRecoveryPending(_))),
            "settings writes must be refused while a recovery is unconfirmed, got {result:?}"
        );
        // The refusal must happen BEFORE the in-memory mutation runs.
        assert!(
            state.config.read().await.http_proxy.is_empty(),
            "the update closure must never have run"
        );
    }

    #[tokio::test]
    async fn confirm_config_recovery_reject_is_a_no_op() {
        let temp_dir = tempfile::tempdir().unwrap();
        let corrupt_bytes = "}}} broken";
        std::fs::write(temp_dir.path().join("config.json"), corrupt_bytes).unwrap();

        let state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");

        let resolved = state
            .confirm_config_recovery(false)
            .await
            .expect("rejecting a pending recovery should succeed (it's a no-op)");
        assert!(
            resolved.recovery_status().is_some_and(|s| !s.confirmed),
            "reject must leave the pending flag exactly as it was"
        );
        assert_eq!(
            std::fs::read_to_string(temp_dir.path().join("config.json")).unwrap(),
            corrupt_bytes,
            "reject must not touch config.json at all"
        );

        // A settings write is still refused after a reject.
        let result = state
            .update_config(
                |cfg| {
                    cfg.http_proxy = "http://nope".to_string();
                    Ok(())
                },
                ConfigUpdateEffects::default(),
            )
            .await;
        assert!(matches!(result, Err(AppError::ConfigRecoveryPending(_))));
    }

    #[tokio::test]
    async fn confirm_config_recovery_accept_persists_and_unblocks_future_writes() {
        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            temp_dir.path().join("config.json"),
            r#"{"http_proxy":"http://salvaged","env_vars":"bad-type"}"#,
        )
        .unwrap();

        let state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");
        assert!(state.config.read().await.recovery_status().is_some());

        let resolved = state
            .confirm_config_recovery(true)
            .await
            .expect("accepting the pending recovery should succeed");
        assert!(
            resolved.recovery_status().is_none(),
            "accept clears the pending flag once persisted"
        );
        assert!(
            state.config.read().await.recovery_status().is_none(),
            "AppState's in-memory config reflects the cleared flag too"
        );

        let on_disk = std::fs::read_to_string(temp_dir.path().join("config.json")).unwrap();
        assert!(
            on_disk.contains("http://salvaged"),
            "config.json now holds the recovered state"
        );

        // Settings writes work normally again.
        state
            .update_config(
                |cfg| {
                    cfg.http_proxy = "http://after-confirm".to_string();
                    Ok(())
                },
                ConfigUpdateEffects::default(),
            )
            .await
            .expect("writes should succeed once the recovery is confirmed");
    }

    #[tokio::test]
    async fn confirm_config_recovery_errors_when_nothing_pending() {
        let temp_dir = tempfile::tempdir().unwrap();
        let state = AppState::new(temp_dir.path().to_path_buf())
            .await
            .expect("app state should initialize");

        let result = state.confirm_config_recovery(true).await;
        assert!(matches!(result, Err(AppError::BadRequest(_))));
        let result = state.confirm_config_recovery(false).await;
        assert!(matches!(result, Err(AppError::BadRequest(_))));
    }
}

#[path = "session_control_tests.rs"]
mod session_control_tests;
