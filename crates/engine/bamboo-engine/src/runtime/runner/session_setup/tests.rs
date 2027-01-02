use crate::runtime::tests::fixed_guidance;
use async_trait::async_trait;

use super::prompt_setup::build_stable_prompt_frame;
use super::tool_schemas::{
    resolve_available_tool_schemas_for_session, resolve_classified_tool_catalog_for_session,
};
use bamboo_agent_core::agent::types::{TaskItem, TaskItemStatus, TaskList};
use bamboo_agent_core::tools::{
    ToolCall, ToolExecutionContext, ToolExecutor, ToolResult, ToolSchema,
};
use bamboo_agent_core::{Message, Session};
use bamboo_domain::{
    CapabilityLoadingClass, CapabilityLoadingMode, EffectiveCallableSet, RuntimeSessionPersistence,
};
use bamboo_skills::runtime_metadata::{
    SKILL_RUNTIME_ACTIVATION_GENERATION_KEY, SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY,
    SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY,
};
use bamboo_skills::{SkillManager, SkillStoreConfig};
use std::sync::{Arc, Mutex};

struct StaticToolExecutor {
    schemas: Vec<ToolSchema>,
}

#[derive(Default)]
struct RecordingToolExecutor {
    calls: Mutex<Vec<ToolCall>>,
    schemas: Vec<ToolSchema>,
}

#[derive(Default)]
struct RecordingPersistence {
    sessions: Mutex<Vec<Session>>,
}

#[async_trait]
impl RuntimeSessionPersistence for RecordingPersistence {
    async fn save_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
        self.sessions
            .lock()
            .expect("recording lock")
            .push(session.clone());
        Ok(())
    }
}

#[async_trait]
impl ToolExecutor for StaticToolExecutor {
    async fn execute(
        &self,
        _call: &ToolCall,
    ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
        Ok(ToolResult::text(true, "ok"))
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        self.schemas.clone()
    }
}

#[async_trait]
impl ToolExecutor for RecordingToolExecutor {
    async fn execute(
        &self,
        call: &ToolCall,
    ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
        self.calls
            .lock()
            .expect("recording tool lock")
            .push(call.clone());
        Ok(ToolResult::text(
            true,
            serde_json::json!({
                "skill_id": "review",
                "instructions": "REPORT_ONLY_ACTIONABLE_FINDINGS"
            })
            .to_string(),
        )
        .with_display_preference("Collapsible"))
    }

    async fn execute_with_context(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
        let result = self.execute(call).await?;
        ctx.emit(bamboo_agent_core::AgentEvent::WorkflowActivated {
            event_id: "test-explicit-review-activation".to_string(),
            session_id: "explicit-review".to_string(),
            workflow_id: "review".to_string(),
            revision: 1,
            invoked_by: "user".to_string(),
        })
        .await;
        Ok(result)
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        self.schemas.clone()
    }
}

fn schema(name: &str) -> ToolSchema {
    ToolSchema::function(
        name.to_string(),
        format!("{name} tool"),
        serde_json::json!({ "type": "object", "properties": {} }),
    )
}

fn mark_test_activation_current(session: &mut Session, skill_id: &str) {
    session.metadata.insert(
        bamboo_skills::runtime_metadata::LOADED_SKILL_IDS_METADATA_KEY.to_string(),
        serde_json::json!([skill_id]).to_string(),
    );
    session.metadata.insert(
        bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.to_string(),
        serde_json::json!({
            "id": skill_id,
            "source": "builtin",
            "revision": 1,
            "kind": "instruction",
            "args": {},
            "invoked_by": "user",
            "activated_at": "2026-07-21T00:00:00Z",
            "status": "active"
        })
        .to_string(),
    );
    session.metadata.insert(
        bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY.to_string(),
        "{}".to_string(),
    );
}

fn record_test_activation_from_pinned_snapshot(session: &mut Session, skill_id: &str) {
    session.metadata.insert(
        bamboo_skills::runtime_metadata::LOADED_SKILL_IDS_METADATA_KEY.to_string(),
        serde_json::json!([skill_id]).to_string(),
    );
    bamboo_skills::record_loaded_workflow_activation(
        &mut session.metadata,
        skill_id,
        "test-context-fingerprint".to_string(),
    )
    .expect("record pinned test activation");
    session
        .metadata
        .remove(bamboo_skills::WORKFLOW_ACTIVATION_EVENT_METADATA_KEY);
}

#[tokio::test]
async fn pending_workflow_deactivation_is_published_and_acked_exactly_once() {
    let persistence = Arc::new(RecordingPersistence::default());
    let config = crate::runtime::config::AgentLoopConfig {
        persistence: Some(persistence.clone()),
        ..Default::default()
    };
    let mut session = Session::new("deactivation-event", "model");
    session.metadata.insert(
        bamboo_skills::WORKFLOW_ACTIVATION_EVENT_METADATA_KEY.to_string(),
        serde_json::json!({
            "type": "workflow.deactivated",
            "workflow_id": "review",
            "revision": 7,
        })
        .to_string(),
    );
    let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(8);
    super::publish_pending_workflow_lifecycle_event(&mut session, &config, &event_tx)
        .await
        .expect("publish pending deactivation");
    super::publish_pending_workflow_lifecycle_event(&mut session, &config, &event_tx)
        .await
        .expect("acked event is a no-op");
    assert!(matches!(
        event_rx.try_recv(),
        Ok(bamboo_agent_core::AgentEvent::WorkflowDeactivated {
            ref session_id,
            ref workflow_id,
            revision: 7,
            ..
        }) if session_id == "deactivation-event" && workflow_id == "review"
    ));
    assert!(event_rx.try_recv().is_err(), "deactivation must emit once");
    assert!(!session
        .metadata
        .contains_key(bamboo_skills::WORKFLOW_ACTIVATION_EVENT_METADATA_KEY));
    assert!(persistence
        .sessions
        .lock()
        .expect("recording lock")
        .last()
        .is_some_and(|saved| !saved
            .metadata
            .contains_key(bamboo_skills::WORKFLOW_ACTIVATION_EVENT_METADATA_KEY)));
}

#[tokio::test]
async fn lifecycle_replay_after_ack_save_failure_has_one_observable_identity() {
    struct FailingPersistence;

    #[async_trait]
    impl RuntimeSessionPersistence for FailingPersistence {
        async fn save_runtime_session(&self, _session: &mut Session) -> std::io::Result<()> {
            Err(std::io::Error::other("simulated acknowledgement crash"))
        }
    }

    let pending = serde_json::json!({
        "type": "workflow.activated",
        "workflow_id": "review",
        "revision": 7,
        "invoked_by": "model",
        "activated_at": "2026-07-20T00:00:00Z",
    })
    .to_string();
    let mut durable_before_crash = Session::new("activation-replay", "model");
    durable_before_crash.metadata.insert(
        bamboo_skills::WORKFLOW_ACTIVATION_EVENT_METADATA_KEY.to_string(),
        pending,
    );

    let mut first_attempt = durable_before_crash.clone();
    let first_config = crate::runtime::config::AgentLoopConfig {
        persistence: Some(Arc::new(FailingPersistence)),
        ..Default::default()
    };
    let (first_tx, mut first_rx) = tokio::sync::mpsc::channel(2);
    super::publish_pending_workflow_lifecycle_event(&mut first_attempt, &first_config, &first_tx)
        .await
        .expect_err("send succeeds but acknowledgement save fails");
    let first = first_rx.recv().await.expect("first delivery");

    // A process restart reloads the durable pre-ack outbox and replays it.
    let persistence = Arc::new(RecordingPersistence::default());
    let restart_config = crate::runtime::config::AgentLoopConfig {
        persistence: Some(persistence),
        ..Default::default()
    };
    let (restart_tx, mut restart_rx) = tokio::sync::mpsc::channel(2);
    super::publish_pending_workflow_lifecycle_event(
        &mut durable_before_crash,
        &restart_config,
        &restart_tx,
    )
    .await
    .expect("restart replay and ack");
    let replay = restart_rx.recv().await.expect("replayed delivery");
    let (first_id, replay_id) = match (&first, &replay) {
        (
            bamboo_agent_core::AgentEvent::WorkflowActivated {
                event_id: first_id, ..
            },
            bamboo_agent_core::AgentEvent::WorkflowActivated {
                event_id: replay_id,
                ..
            },
        ) => (first_id, replay_id),
        other => panic!("unexpected lifecycle events: {other:?}"),
    };
    assert_eq!(first_id, replay_id, "replay identity must be stable");

    let mut consumer = crate::runtime::execution::AgentRunner::new();
    consumer.push_critical_event(first);
    consumer.push_critical_event(replay);
    assert_eq!(
        consumer.last_critical_events.len(),
        1,
        "idempotent consumer exposes one state transition"
    );
}

#[tokio::test]
async fn session_setup_publishes_current_skill_allowlist_before_tool_execution() {
    let directory = tempfile::tempdir().expect("tempdir");
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        directory.path().join("skills"),
    )));
    manager.initialize().await.expect("initialize skills");
    let persistence = Arc::new(RecordingPersistence::default());
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(manager.clone()),
        persistence: Some(persistence.clone()),
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: Vec::new(),
    };
    let mut session = Session::new("selection-publish", "model");
    let (event_tx, _event_rx) = tokio::sync::mpsc::channel(8);
    session.metadata.insert(
        "skill_runtime_loaded_skill_ids".to_string(),
        "[\"review\"]".to_string(),
    );

    super::prepare_session_for_loop(
        &mut session,
        "Review the current changes",
        &config,
        &tools,
        None,
        "selection-publish",
        &crate::runtime::runner::logging::DebugLogger::new(false),
        false,
        &event_tx,
    )
    .await
    .expect("session setup");

    let current_ids = session
        .metadata
        .get(SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY)
        .unwrap_or_else(|| {
            panic!(
                "current runtime selection metadata; activation_error={:?}",
                session
                    .metadata
                    .get(bamboo_skills::runtime_metadata::SKILL_RUNTIME_ACTIVATION_ERROR_KEY)
            )
        });
    assert!(current_ids.contains("review"));
    assert!(!current_ids.contains("plan"));
    let candidate_snapshot = manager
        .store()
        .export_activation_snapshot("selection-publish")
        .await
        .expect("immutable automatic candidate pin");
    assert_eq!(
        candidate_snapshot.skills.len(),
        1,
        "automatic activation must pin only the unique matched Skill"
    );
    assert!(candidate_snapshot.skills.contains_key("review"));
    assert!(
        !session
            .metadata
            .contains_key(bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY),
        "automatic catalog publication must remain metadata-only"
    );
    let published_catalog = session
        .metadata
        .get(bamboo_skills::runtime_metadata::SKILL_RUNTIME_SELECTED_CATALOG_KEY)
        .expect("metadata-only catalog publication");
    assert!(published_catalog.contains("review"));
    assert!(!published_catalog.contains("pinned instructions"));
    assert!(
        !session
            .metadata
            .contains_key("skill_runtime_loaded_skill_ids"),
        "a new automatic selection must not inherit the previous run's activation"
    );
    let saved = persistence.sessions.lock().expect("recording lock");
    let published = saved.last().expect("selection published");
    let ids = published
        .metadata
        .get(SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY)
        .expect("runtime selection metadata");
    assert!(ids.contains("review"));
    assert!(!ids.contains("plan"));
}

#[tokio::test]
async fn oversized_workspace_bundles_do_not_block_model_setup() {
    let directory = tempfile::tempdir().unwrap();
    let workspace = directory.path().join("workspace");
    let skills = workspace.join(".bamboo/skills");
    for id in ["healthy-skill", "oversized-skill", "oversized-workflow"] {
        let root = skills.join(id);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("SKILL.md"),
            format!("---\nname: {id}\ndescription: Test bundle {id}\n---\nInstructions\n"),
        )
        .unwrap();
        if id != "healthy-skill" {
            std::fs::create_dir(root.join("scripts")).unwrap();
            std::fs::File::create(root.join("scripts/large.bin"))
                .unwrap()
                .set_len(11_600_174)
                .unwrap();
        }
    }
    std::fs::write(
        skills.join("oversized-workflow/workflow.yaml"),
        "id: oversized-workflow\nname: Test workflow\ndescription: Runs tools\nversion: '1'\ncomposition:\n  type: call\n  tool: read_file\n  args: {}\n",
    )
    .unwrap();
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        directory.path().join("global-skills"),
    )));
    manager.initialize().await.unwrap();
    for (session_id, selection) in [
        ("ordinary-chat", None),
        ("healthy-selection", Some(vec!["healthy-skill".to_string()])),
    ] {
        let mut session = Session::new(session_id, "model");
        session.set_workspace_path_meta(workspace.to_string_lossy());
        let config = crate::runtime::config::AgentLoopConfig {
            skill_manager: Some(manager.clone()),
            selected_skill_ids: selection,
            ..Default::default()
        };
        let context = super::legacy_instruction::prepare_context(
            &mut session,
            "Hello",
            &config,
            session_id,
            &crate::runtime::runner::logging::DebugLogger::new(false),
            false,
        )
        .await
        .expect("bundle-local failures must not block model setup");
        if config.selected_skill_ids.is_some() {
            assert!(context.contains("explicitly selected `healthy-skill`"));
        }
        assert!(!context.contains("oversized-skill"));
        assert!(!context.contains("oversized-workflow"));
    }
    let store = manager.store_for_workspace(Some(&workspace)).await.unwrap();
    for (catalog, id) in [
        (store.skill_catalog_snapshot().await, "oversized-skill"),
        (
            store.workflow_catalog_snapshot().await,
            "oversized-workflow",
        ),
    ] {
        let entry = catalog.entries.iter().find(|entry| entry.id == id).unwrap();
        assert_eq!(entry.status, bamboo_skills::WorkflowStatus::Invalid);
        assert!(entry
            .last_error
            .as_deref()
            .unwrap()
            .contains("11600174 > 8388608 bytes"));
    }
}

#[tokio::test]
async fn oversized_replacement_preserves_restorable_legacy_activation() {
    let directory = tempfile::tempdir().unwrap();
    let skills = SkillStoreConfig::for_directory(directory.path().join("skills"));
    let root = skills.skills_dir.join("retained-skill");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join("SKILL.md"),
        "---\nname: retained-skill\ndescription: Retained skill\n---\nOriginal instructions\n",
    )
    .unwrap();
    let first = Arc::new(SkillManager::with_config(skills.clone()));
    first.initialize().await.unwrap();
    std::fs::File::create(root.join("large.bin"))
        .unwrap()
        .set_len(11_600_174)
        .unwrap();

    let session_id = "restorable-after-oversize";
    let mut session = Session::new(session_id, "model");
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(first),
        selected_skill_ids: Some(vec!["retained-skill".to_string()]),
        ..Default::default()
    };
    let logger = crate::runtime::runner::logging::DebugLogger::new(false);
    let context = super::legacy_instruction::prepare_context(
        &mut session,
        "Hello",
        &config,
        session_id,
        &logger,
        false,
    )
    .await
    .expect("legacy activation uses the last good bundle");
    assert!(context.contains("explicitly selected `retained-skill`"));
    record_test_activation_from_pinned_snapshot(&mut session, "retained-skill");
    drop(config);

    let restarted = Arc::new(SkillManager::with_config(skills));
    restarted.initialize().await.unwrap();
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(restarted.clone()),
        ..Default::default()
    };
    let context = super::legacy_instruction::prepare_context(
        &mut session,
        "Continue",
        &config,
        session_id,
        &logger,
        true,
    )
    .await
    .expect("restored activation must reach model setup");
    assert!(context.contains("Explicit Workflow Already Activated"));
    assert!(restarted.store().activation_was_restored(session_id).await);
}

#[tokio::test]
async fn automatic_selection_preserves_prompt_budget_when_resuming_without_candidates() {
    let directory = tempfile::tempdir().unwrap();
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        directory.path().join("skills"),
    )));
    manager.initialize().await.unwrap();
    let logger = crate::runtime::runner::logging::DebugLogger::new(false);

    for (session_id, max_context_tokens, shows_guidance) in [
        ("no-match-resume", 128_000, true),
        ("tiny-context-resume", 100, false),
    ] {
        let config = crate::runtime::config::AgentLoopConfig {
            skill_manager: Some(manager.clone()),
            token_budget: Some(bamboo_domain::TokenBudget::for_model(max_context_tokens)),
            ..Default::default()
        };
        let mut session = Session::new(session_id, "model");
        let before = super::legacy_instruction::prepare_context(
            &mut session,
            "with this",
            &config,
            session_id,
            &logger,
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            before.contains("Discover a Skill when one could help."),
            shows_guidance
        );
        let diagnostic_key = bamboo_skills::WORKFLOW_CATALOG_DIAGNOSTIC_METADATA_KEY;
        let diagnostic = session.metadata[diagnostic_key].clone();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&diagnostic).unwrap()["automatic_outcome"],
            "no_match"
        );

        let resumed = super::legacy_instruction::prepare_context(
            &mut session,
            "with this",
            &config,
            session_id,
            &logger,
            true,
        )
        .await
        .unwrap();
        assert_eq!(resumed, before);
        assert_eq!(session.metadata[diagnostic_key], diagnostic);
    }
}

#[tokio::test]
async fn retained_automatic_candidates_resume_the_workflow_that_was_loaded() {
    let directory = tempfile::tempdir().unwrap();
    let skills_dir = directory.path().join("skills");
    for id in ["pdf", "docx"] {
        let root = skills_dir.join(id);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("SKILL.md"),
            format!("---\nname: {id}\ndescription: Generate portable documents\n---\n{id} instructions\n"),
        )
        .unwrap();
    }
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        skills_dir,
    )));
    manager.initialize().await.unwrap();
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(manager.clone()),
        ..Default::default()
    };
    let logger = crate::runtime::runner::logging::DebugLogger::new(false);
    let id = "automatic-activation-resume";
    let mut session = Session::new(id, "model");
    let prompt = super::legacy_instruction::prepare_context(
        &mut session,
        "Generate portable documents",
        &config,
        id,
        &logger,
        false,
    )
    .await
    .unwrap();
    assert!(prompt.contains("- skill_id: `pdf`") && prompt.contains("- skill_id: `docx`"));
    let candidates = manager
        .store()
        .export_activation_snapshot(id)
        .await
        .unwrap();
    session.metadata.insert(
        bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY.into(),
        serde_json::to_string(&candidates).unwrap(),
    );
    record_test_activation_from_pinned_snapshot(&mut session, "pdf");

    let resumed = super::legacy_instruction::prepare_context(
        &mut session,
        "Continue",
        &config,
        id,
        &logger,
        true,
    )
    .await
    .unwrap();
    assert!(resumed.contains("The `pdf` workflow was loaded"));
    assert!(!resumed.contains("docx"));
    assert!(super::legacy_instruction::active_context_block(&session).is_some());
    let snapshot: bamboo_skills::SkillActivationSnapshot = serde_json::from_str(
        &session.metadata[bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY],
    )
    .unwrap();
    assert_eq!(snapshot.skills.into_keys().collect::<Vec<_>>(), ["pdf"]);
}

#[tokio::test]
async fn pre_execute_explicit_snapshot_restores_after_restart_without_suspended_runtime() {
    let directory = tempfile::tempdir().expect("tempdir");
    let config = SkillStoreConfig::for_directory(directory.path().join("skills"));
    let first = Arc::new(SkillManager::with_config(config.clone()));
    first.initialize().await.expect("initialize first manager");
    let review = first
        .store()
        .skill_catalog_snapshot()
        .await
        .entries
        .into_iter()
        .find(|entry| entry.id == "review" && entry.winner)
        .expect("review entry");
    let selected_ids = [review.id.clone()];
    let activation = first
        .resolve_and_pin_activation_for_request_with_mode_and_budget(
            "pre-execute-restart",
            &std::collections::BTreeSet::new(),
            Some(&selected_ids),
            None,
            None,
            bamboo_skills::DEFAULT_WORKFLOW_CATALOG_CONTEXT_TOKENS,
        )
        .await
        .expect("pin first process candidate");
    let snapshot = first
        .store()
        .export_activation_snapshot("pre-execute-restart")
        .await
        .expect("export candidate");
    let selection = bamboo_skills::WorkflowSelection {
        id: review.id,
        source: review.source,
        revision: review.revision,
        args: serde_json::json!({}),
    };
    let mut session = Session::new("pre-execute-restart", "model");
    session.metadata.insert(
        bamboo_skills::WORKFLOW_SELECTION_METADATA_KEY.to_string(),
        serde_json::to_string(&selection).expect("selection JSON"),
    );
    bamboo_skills::persist_explicit_workflow_candidate(
        &mut session.metadata,
        &selection,
        &activation,
        &snapshot,
    )
    .expect("persist candidate");
    first
        .release_activation_for_workspace("pre-execute-restart", None)
        .await
        .expect("simulate process exit");
    drop(first);

    let restarted = Arc::new(SkillManager::with_config(config));
    restarted
        .initialize()
        .await
        .expect("initialize restarted manager");
    let loop_config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(restarted.clone()),
        selected_skill_ids: Some(selected_ids.to_vec()),
        ..Default::default()
    };
    let loaded = super::skill_context::load_skill_context(
        &loop_config,
        &session,
        "pre-execute-restart",
        "Review this change",
        false,
    )
    .await
    .expect("restore chat-boundary candidate without suspended runtime");
    assert_eq!(loaded.selected_skill_ids, vec!["review"]);
    assert_eq!(loaded.skill_revisions["review"], selection.revision);
    assert!(
        restarted
            .store()
            .activation_was_restored("pre-execute-restart")
            .await,
        "restart must use durable pinned bytes, not silently re-resolve live catalog"
    );
}

#[tokio::test]
async fn session_setup_requires_model_issued_load_for_one_explicit_skill() {
    let directory = tempfile::tempdir().expect("tempdir");
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        directory.path().join("skills"),
    )));
    manager.initialize().await.expect("initialize skills");
    let persistence = Arc::new(RecordingPersistence::default());
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(manager),
        selected_skill_ids: Some(vec!["review".to_string()]),
        persistence: Some(persistence.clone()),
        ..Default::default()
    };
    let tools = RecordingToolExecutor {
        calls: Mutex::new(Vec::new()),
        schemas: vec![schema("load_skill")],
    };
    let mut session = Session::new("explicit-review", "model");
    let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(8);

    super::prepare_session_for_loop(
        &mut session,
        "Review this change",
        &config,
        &tools,
        None,
        "explicit-review",
        &crate::runtime::runner::logging::DebugLogger::new(false),
        false,
        &event_tx,
    )
    .await
    .expect("session setup");

    let calls = tools.calls.lock().expect("recording tool lock");
    assert!(
        calls.is_empty(),
        "the runtime must not impersonate the model"
    );
    assert!(session.messages.iter().all(|message| {
        !message.content.contains("## Explicit Workflow Activated")
            && !message.content.contains("REPORT_ONLY_ACTIONABLE_FINDINGS")
    }));
    assert!(
        super::prompt_envelope::build_active_workflow_context_block(&session).is_none(),
        "the workflow is not active until the model-issued load_skill succeeds"
    );
    assert!(
        event_rx.try_recv().is_err(),
        "selection alone must not emit WorkflowActivated"
    );
    assert!(!session
        .metadata
        .contains_key("skill_runtime_loaded_skill_ids"));
    let skill_context = session
        .metadata
        .get("skill.context")
        .expect("required activation context");
    assert!(skill_context.contains("## Required Explicit Workflow Activation"));
    assert!(skill_context.contains("first response step MUST be exactly one `load_skill` call"));
    assert!(skill_context.contains("review"));
    assert!(session.messages.iter().all(|message| {
        !message
            .content
            .contains("## Required Explicit Workflow Activation")
    }));

    let saved = persistence.sessions.lock().expect("recording lock");
    assert!(saved.iter().all(|saved_session| !saved_session
        .metadata
        .contains_key("skill_runtime_loaded_skill_ids")));
}

#[tokio::test]
async fn permission_style_second_prepare_preserves_unchanged_explicit_activation() {
    let directory = tempfile::tempdir().expect("tempdir");
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        directory.path().join("skills"),
    )));
    manager.initialize().await.expect("initialize skills");
    let persistence = Arc::new(RecordingPersistence::default());
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(manager),
        selected_skill_ids: Some(vec!["review".to_string()]),
        persistence: Some(persistence),
        ..Default::default()
    };
    let tools = RecordingToolExecutor {
        calls: Mutex::new(Vec::new()),
        schemas: vec![schema("load_skill")],
    };
    let mut session = Session::new("explicit-review-resume", "model");
    let logger = crate::runtime::runner::logging::DebugLogger::new(false);
    let (event_tx, _event_rx) = tokio::sync::mpsc::channel(8);

    super::prepare_session_for_loop(
        &mut session,
        "Review this change",
        &config,
        &tools,
        None,
        "explicit-review-resume",
        &logger,
        false,
        &event_tx,
    )
    .await
    .expect("initial explicit setup");
    assert!(super::skill_context::explicit_activation_pending(&session));
    record_test_activation_from_pinned_snapshot(&mut session, "review");
    assert!(!super::skill_context::explicit_activation_pending(&session));

    // Mirrors re-entry after a permission/tool suspension: same session, same
    // explicit workflow, and a second prepare before the model continues.
    super::prepare_session_for_loop(
        &mut session,
        "Review this change",
        &config,
        &tools,
        None,
        "explicit-review-resume",
        &logger,
        true,
        &event_tx,
    )
    .await
    .expect("resume explicit setup");

    assert_eq!(
        session
            .metadata
            .get("skill_runtime_loaded_skill_ids")
            .map(String::as_str),
        Some("[\"review\"]")
    );
    assert!(!super::skill_context::explicit_activation_pending(&session));
    let skill_context = session
        .metadata
        .get("skill.context")
        .expect("restored activation context");
    assert!(!skill_context.contains("## Required Explicit Workflow Activation"));
    assert!(skill_context.contains("## Explicit Workflow Already Activated"));
    assert!(
        skill_context.contains("Do not call `load_skill` again solely because execution resumed")
    );
    assert!(session.messages.iter().all(|message| {
        !message
            .content
            .contains("## Explicit Workflow Already Activated")
    }));
    assert!(tools.calls.lock().expect("recording tool lock").is_empty());
}

#[test]
fn activation_reset_preserves_same_explicit_and_clears_superseded_selection() {
    let explicit_review = super::skill_context::SkillContextLoadResult {
        selected_skill_ids: vec!["review".to_string()],
        selection_source: Some("explicit".to_string()),
        ..Default::default()
    };
    let mut session = Session::new("activation-reset", "model");
    mark_test_activation_current(&mut session, "review");

    super::skill_context::reset_activation_state_for_new_selection(&mut session, &explicit_review);
    assert_eq!(
        session
            .metadata
            .get("skill_runtime_loaded_skill_ids")
            .map(String::as_str),
        Some("[\"review\"]")
    );

    let explicit_plan = super::skill_context::SkillContextLoadResult {
        selected_skill_ids: vec!["plan".to_string()],
        selection_source: Some("explicit".to_string()),
        ..Default::default()
    };
    super::skill_context::reset_activation_state_for_new_selection(&mut session, &explicit_plan);
    assert!(!session
        .metadata
        .contains_key("skill_runtime_loaded_skill_ids"));

    mark_test_activation_current(&mut session, "review");
    let automatic_review = super::skill_context::SkillContextLoadResult {
        selected_skill_ids: vec!["review".to_string()],
        selection_source: Some("auto".to_string()),
        ..Default::default()
    };
    super::skill_context::reset_activation_state_for_new_selection(&mut session, &automatic_review);
    assert!(!session
        .metadata
        .contains_key("skill_runtime_loaded_skill_ids"));
}

#[tokio::test]
async fn legacy_runner_parity_preserves_typed_resume_context_and_original_checkpoint() {
    let directory = tempfile::tempdir().expect("tempdir");
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        directory.path().join("skills"),
    )));
    manager.initialize().await.expect("initialize skills");
    let review = manager
        .store()
        .skill_catalog_snapshot()
        .await
        .entries
        .into_iter()
        .find(|entry| entry.id == "review" && entry.winner)
        .expect("current review");
    let selection = bamboo_skills::WorkflowSelection {
        id: review.id,
        source: review.source,
        revision: review.revision,
        args: serde_json::json!({}),
    };
    let persistence = Arc::new(RecordingPersistence::default());
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(manager),
        selected_skill_ids: Some(vec!["review".into()]),
        persistence: Some(persistence.clone()),
        skip_initial_user_message: true,
        ..Default::default()
    };
    let tools = RecordingToolExecutor {
        schemas: vec![schema("load_skill")],
        ..Default::default()
    };
    let mut session = Session::new("legacy-runner-parity-resume", "model");
    session.metadata.insert(
        bamboo_skills::WORKFLOW_SELECTION_METADATA_KEY.into(),
        serde_json::to_string(&selection).unwrap(),
    );
    session.add_message(Message::user("original user"));
    let logger = crate::runtime::runner::logging::DebugLogger::new(false);
    let (event_tx, _event_rx) = tokio::sync::mpsc::channel(8);
    super::prepare_session_for_loop(
        &mut session,
        "Review this change",
        &config,
        &tools,
        None,
        "legacy-runner-parity-resume",
        &logger,
        false,
        &event_tx,
    )
    .await
    .expect("prepare real typed candidate");
    record_test_activation_from_pinned_snapshot(&mut session, "review");
    session.add_message(Message::assistant(
        "",
        Some(vec![ToolCall::function(
            "original-load-call",
            "load_skill",
            r#"{"skill_id":"review"}"#,
        )]),
    ));
    session.add_message(Message::tool_result_with_status(
        "original-load-call",
        "loaded",
        true,
    ));
    let messages = serde_json::to_value(&session.messages).unwrap();
    let raw_durable =
        session.metadata[bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY].clone();
    let durable: bamboo_skills::DurableWorkflowActivation =
        serde_json::from_str(&raw_durable).unwrap();
    let instructions = &durable.snapshot.skills["review"].definition.prompt;
    let block = super::prompt_envelope::build_active_workflow_context_block(&session).unwrap();
    assert_eq!(
        block.block_type,
        bamboo_agent_core::ContextBlockType::WorkflowRuntime
    );
    assert_eq!(
        block.title,
        format!("Active Workflow: review@{}", selection.revision)
    );
    assert_eq!(block.content, format!(
        "workflow_id: review\nsource: Builtin\nrevision: {}\nargs: {{}}\ncontext_fingerprint: test-context-fingerprint\n\n### Instructions\n{}\n\n### Dynamic Context\n[]",
        selection.revision, instructions));
    assert_eq!(
        block.metadata,
        Some(serde_json::json!({"workflow_id":"review",
        "source":"builtin", "revision":selection.revision,
        "context_fingerprint":"test-context-fingerprint"}))
    );
    super::prepare_session_for_loop(
        &mut session,
        "Review this change",
        &config,
        &tools,
        None,
        "legacy-runner-parity-resume",
        &logger,
        true,
        &event_tx,
    )
    .await
    .expect("resume same pinned selection");
    assert_eq!(
        session.metadata[bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY],
        raw_durable
    );
    assert_eq!(serde_json::to_value(&session.messages).unwrap(), messages);
    assert_eq!(
        super::prompt_envelope::build_active_workflow_context_block(&session),
        Some(block)
    );
    assert_eq!(
        crate::runtime::runner::round_lifecycle::required_tool_for_session(&session),
        None
    );
    assert!(
        tools.calls.lock().unwrap().is_empty(),
        "setup cannot issue a model load"
    );
    let saved = persistence.sessions.lock().unwrap();
    assert_eq!(
        saved.last().unwrap().metadata[bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY],
        raw_durable
    );
}

#[test]
fn legacy_runner_parity_preserves_raw_terminal_schema_and_degraded_round_contract() {
    let mut session = Session::new("legacy-runner-parity-degraded", "model");
    session
        .metadata
        .insert("skill_runtime_selection_source".into(), "explicit".into());
    session.metadata.insert(
        "skill_runtime_selected_skill_ids".into(),
        r#"["review"]"#.into(),
    );
    let tools = StaticToolExecutor {
        schemas: vec![
            schema("load_skill"),
            schema("functions.load_skill"),
            schema("Read"),
        ],
    };
    let config = crate::runtime::config::AgentLoopConfig::default();
    assert_eq!(
        crate::runtime::runner::round_lifecycle::required_tool_for_session(&session),
        Some("load_skill")
    );
    session.metadata.insert(
        bamboo_skills::runtime_metadata::SKILL_RUNTIME_ACTIVATION_ERROR_KEY.into(),
        r#"{"code":"provider_failed","recoverable":true}"#.into(),
    );
    assert_eq!(
        crate::runtime::runner::round_lifecycle::required_tool_for_session(&session),
        None
    );
    assert!(super::prompt_envelope::build_active_workflow_context_block(&session).is_none());
    let names = resolve_available_tool_schemas_for_session(&config, &tools, &session)
        .into_iter()
        .map(|s| s.function.name)
        .collect::<Vec<_>>();
    assert!(!names.iter().any(|name| name == "load_skill"));
    assert!(
        names.iter().any(|name| name == "functions.load_skill"),
        "legacy terminal schema filtering uses the raw name, unlike the first-call gate"
    );
    assert!(names.iter().any(|name| name == "Read"));
    session
        .metadata
        .insert("skill_runtime_selection_source".into(), "auto".into());
    assert!(
        resolve_available_tool_schemas_for_session(&config, &tools, &session)
            .iter()
            .any(|s| s.function.name == "load_skill")
    );
}

#[tokio::test]
async fn pin_failure_clears_stale_runtime_selection_and_revision_metadata() {
    let directory = tempfile::tempdir().expect("tempdir");
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        directory.path().join("skills"),
    )));
    manager.initialize().await.expect("initialize skills");
    let review = vec!["review".to_string()];
    for index in 0..256 {
        manager
            .store()
            .pin_current_activation(&format!("capacity-{index}"), &review, None)
            .await
            .expect("fill active snapshot capacity");
    }
    let persistence = Arc::new(RecordingPersistence::default());
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(manager),
        selected_skill_ids: Some(review),
        persistence: Some(persistence.clone()),
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: Vec::new(),
    };
    let mut session = Session::new("over-capacity", "model");
    let (event_tx, _event_rx) = tokio::sync::mpsc::channel(8);
    session.metadata.insert(
        SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY.to_string(),
        r#"["plan"]"#.to_string(),
    );
    session.metadata.insert(
        SKILL_RUNTIME_ACTIVATION_GENERATION_KEY.to_string(),
        "999".to_string(),
    );
    session.metadata.insert(
        SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY.to_string(),
        r#"{"plan":999}"#.to_string(),
    );

    super::prepare_session_for_loop(
        &mut session,
        "review",
        &config,
        &tools,
        None,
        "over-capacity",
        &crate::runtime::runner::logging::DebugLogger::new(false),
        false,
        &event_tx,
    )
    .await
    .expect_err("capacity failure must reject the run before model execution");

    assert!(session
        .metadata
        .get(bamboo_skills::runtime_metadata::SKILL_RUNTIME_ACTIVATION_ERROR_KEY)
        .is_some_and(|message| message.contains("capacity")));
    let saved = persistence.sessions.lock().expect("recording lock");
    assert!(saved.iter().any(|published| {
        published
            .metadata
            .get(bamboo_skills::runtime_metadata::SKILL_RUNTIME_ACTIVATION_ERROR_KEY)
            .is_some_and(|message| message.contains("capacity"))
    }));
}

#[test]
fn resolve_available_tool_schemas_uses_executor_when_registry_empty() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("z_tool"), schema("a_tool")],
    };
    let session = Session::new("session-1", "model");

    let resolved = resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names: Vec<&str> = resolved
        .iter()
        .map(|item| item.function.name.as_str())
        .collect();

    assert_eq!(names, vec!["a_tool", "z_tool"]);
}

#[test]
fn resolve_available_tool_schemas_dedupes_and_merges_additional_entries() {
    let config = crate::runtime::config::AgentLoopConfig {
        additional_tool_schemas: vec![schema("b_tool"), schema("a_tool")],
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: vec![schema("a_tool"), schema("z_tool")],
    };
    let session = Session::new("session-1", "model");

    let resolved = resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names: Vec<&str> = resolved
        .iter()
        .map(|item| item.function.name.as_str())
        .collect();

    assert_eq!(names, vec!["a_tool", "b_tool", "z_tool"]);
}

#[test]
fn resolve_available_tool_schemas_excludes_disabled_tools() {
    let config = crate::runtime::config::AgentLoopConfig {
        additional_tool_schemas: vec![schema("b_tool")],
        disabled_tools: ["a_tool".to_string(), "b_tool".to_string()]
            .into_iter()
            .collect(),
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: vec![schema("a_tool"), schema("z_tool")],
    };
    let session = Session::new("session-1", "model");

    let resolved = resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names: Vec<&str> = resolved
        .iter()
        .map(|item| item.function.name.as_str())
        .collect();

    assert_eq!(names, vec!["z_tool"]);
}

#[test]
fn resolve_available_tool_schemas_hides_load_skill_after_activation() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("load_skill"), schema("read_skill_resource")],
    };
    let mut session = Session::new("session-loaded-skill", "model");
    session.metadata.insert(
        "skill_runtime_loaded_skill_ids".to_string(),
        "[\"review\"]".to_string(),
    );
    session.metadata.insert(
        "skill_runtime_selected_skill_ids".to_string(),
        "[\"review\"]".to_string(),
    );
    session.metadata.insert(
        "skill_runtime_selection_source".to_string(),
        "explicit".to_string(),
    );

    let resolved = resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names = resolved
        .iter()
        .map(|schema| schema.function.name.as_str())
        .collect::<Vec<_>>();

    assert!(!names.contains(&"load_skill"));
    assert!(names.contains(&"read_skill_resource"));
}

#[test]
fn resolve_available_tool_schemas_keeps_load_skill_for_new_automatic_selection() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("load_skill"), schema("read_skill_resource")],
    };
    let mut session = Session::new("session-auto-after-loaded-skill", "model");
    session.metadata.insert(
        "skill_runtime_loaded_skill_ids".to_string(),
        "[\"review\"]".to_string(),
    );
    session.metadata.insert(
        "skill_runtime_selected_skill_ids".to_string(),
        "[\"debug\",\"review\"]".to_string(),
    );
    session.metadata.insert(
        "skill_runtime_selection_source".to_string(),
        "auto".to_string(),
    );

    let resolved = resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names = resolved
        .iter()
        .map(|schema| schema.function.name.as_str())
        .collect::<Vec<_>>();

    assert!(names.contains(&"load_skill"));
    assert!(names.contains(&"read_skill_resource"));
}

#[test]
fn explicit_activation_state_becomes_current_only_after_successful_model_load() {
    let mut session = Session::new("explicit-activation-state", "model");
    session.metadata.insert(
        "skill_runtime_selection_source".to_string(),
        "explicit".to_string(),
    );
    session.metadata.insert(
        "skill_runtime_selected_skill_ids".to_string(),
        "[\"review\"]".to_string(),
    );
    assert!(super::skill_context::explicit_activation_pending(&session));

    mark_test_activation_current(&mut session, "review");

    assert!(!super::skill_context::explicit_activation_pending(&session));
    assert_eq!(
        session
            .metadata
            .get("skill_runtime_loaded_skill_ids")
            .map(String::as_str),
        Some("[\"review\"]")
    );
}

#[test]
fn resolve_available_tool_schemas_excludes_canonicalized_disabled_tool_aliases() {
    let config = crate::runtime::config::AgentLoopConfig {
        disabled_tools: [
            "apply_patch".to_string(),
            "FileExists".to_string(),
            "sub_session_manager".to_string(),
        ]
        .into_iter()
        .collect(),
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: vec![
            schema("Edit"),
            schema("GetFileInfo"),
            schema("SubAgent"),
            schema("Write"),
        ],
    };
    let session = Session::new("session-1", "model");

    let resolved = resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names: Vec<&str> = resolved
        .iter()
        .map(|item| item.function.name.as_str())
        .collect();

    assert_eq!(names, vec!["Write"]);
}

#[test]
fn legacy_projection_uses_real_descriptions_for_deferred_tools() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("Read"), schema("Sleep"), schema("scheduler")],
    };
    let session = Session::new("session-1", "model");

    let resolved = resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names: Vec<&str> = resolved
        .iter()
        .map(|item| item.function.name.as_str())
        .collect();

    assert_eq!(names, vec!["Read", "Sleep", "scheduler"]);

    assert_eq!(
        serde_json::to_value(&resolved).unwrap(),
        serde_json::to_value(&tools.schemas).unwrap()
    );
}

#[test]
fn classified_catalog_drives_legacy_projection_without_hiding_deferred_tools() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: [
            "Bash",
            "BashInput",
            "BashOutput",
            "KillShell",
            "exec_command",
            "write_stdin",
            "Read",
            "Grep",
            "Edit",
            "Write",
            "Glob",
            "GetFileInfo",
            "load_skill",
            "workflow_run",
            "custom_tool",
            "mcp__alpha__inspect",
            "mcp__beta__inspect",
            "Workspace",
            "request_permissions",
        ]
        .into_iter()
        .map(schema)
        .collect(),
    };
    let session = Session::new("classified-catalog", "model");

    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &session);
    let classes = catalog
        .iter()
        .map(|entry| (entry.execution_name(), entry.loading_class()))
        .collect::<std::collections::BTreeMap<_, _>>();

    for name in [
        "exec_command",
        "write_stdin",
        "Read",
        "Grep",
        "Edit",
        "Write",
    ] {
        assert_eq!(classes[name], CapabilityLoadingClass::Core, "{name}");
    }
    for name in [
        "Glob",
        "GetFileInfo",
        "load_skill",
        "workflow_run",
        "custom_tool",
        "mcp__alpha__inspect",
        "mcp__beta__inspect",
    ] {
        assert_eq!(classes[name], CapabilityLoadingClass::Deferred, "{name}");
    }
    for name in [
        "Workspace",
        "request_permissions",
        "Bash",
        "BashInput",
        "BashOutput",
        "KillShell",
    ] {
        assert_eq!(classes[name], CapabilityLoadingClass::HostOnly, "{name}");
    }

    let model_names = resolve_available_tool_schemas_for_session(&config, &tools, &session)
        .into_iter()
        .map(|schema| schema.function.name)
        .collect::<std::collections::BTreeSet<_>>();
    for name in [
        "Glob",
        "GetFileInfo",
        "load_skill",
        "workflow_run",
        "custom_tool",
        "mcp__alpha__inspect",
        "mcp__beta__inspect",
    ] {
        assert!(model_names.contains(name), "legacy projection lost {name}");
    }
    for name in [
        "Workspace",
        "request_permissions",
        "Bash",
        "BashInput",
        "BashOutput",
        "KillShell",
    ] {
        assert!(!model_names.contains(name), "HostOnly leaked: {name}");
    }

    let discovery_names =
        crate::capability_discovery::project_classified_tool_capability_metadata(&catalog)
            .into_iter()
            .map(|entry| entry.canonical_name)
            .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        discovery_names, model_names,
        "legacy provider projection and discovery must consume one classified catalog"
    );
}

#[test]
fn default_models_use_yielding_shell_and_resident_view_image() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = bamboo_tools::BuiltinToolExecutor::new();
    let session = Session::new("yielding-shell-catalog", "model");
    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &session);
    let discovery =
        crate::capability_discovery::project_classified_tool_capability_metadata(&catalog);
    for mode in [
        CapabilityLoadingMode::LegacyFullCatalog,
        CapabilityLoadingMode::Progressive,
        CapabilityLoadingMode::StickyFallback,
    ] {
        let callable = EffectiveCallableSet::from_catalog(
            &catalog,
            mode,
            ["exec_command", "write_stdin", "default::write_stdin"],
        );
        assert!(callable.contains_execution_name("exec_command"));
        assert!(callable.contains_execution_name("write_stdin"));
        assert!(callable.contains_execution_name("ViewImage"));
        for retired in ["Bash", "bash", "BashInput", "BashOutput", "KillShell"] {
            assert!(
                callable.resolve_callable_reference(retired).is_none(),
                "{retired}"
            );
            assert!(!discovery
                .iter()
                .any(|entry| entry.canonical_name == retired));
        }
    }
    let prompt = build_stable_prompt_frame(
        &session,
        &config,
        &resolve_available_tool_schemas_for_session(&config, &tools, &session),
        &[],
        &Default::default(),
    );
    assert!(!prompt.instructions().contains("write_stdin"));
    assert!(!prompt.tool_guide.contains("write_stdin"));
    assert!(!prompt.tool_guide.contains("exec_command"));

    for disabled in [
        "bash",
        "Bash",
        "default::execute_command",
        "exec_command",
        "write_stdin",
        "BashOutput",
    ] {
        let config = crate::runtime::config::AgentLoopConfig {
            disabled_tools: [disabled.into()].into(),
            ..Default::default()
        };
        let schemas = resolve_available_tool_schemas_for_session(&config, &tools, &session);
        assert!(
            !schemas.iter().any(|schema| matches!(
                schema.function.name.as_str(),
                "bash" | "exec_command" | "write_stdin"
            )),
            "{disabled}"
        );
    }
}

#[test]
fn progressive_effective_set_intersects_final_session_eligible_catalog() {
    let config = crate::runtime::config::AgentLoopConfig {
        disabled_tools: std::collections::BTreeSet::from(["Glob".to_string()]),
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: ["Read", "Glob", "custom_tool", "Workspace"]
            .into_iter()
            .map(schema)
            .collect(),
    };
    let session = Session::new("progressive-session-eligibility", "model");

    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &session);
    let effective = EffectiveCallableSet::from_catalog(
        &catalog,
        CapabilityLoadingMode::Progressive,
        ["Glob", "custom_tool", "Workspace", "missing_tool"],
    );

    assert_eq!(
        effective.execution_names().collect::<Vec<_>>(),
        vec!["Read", "custom_tool"]
    );
    assert!(!effective.contains_execution_name("Glob"));
    assert!(!effective.contains_execution_name("Workspace"));
    assert!(!effective.contains_execution_name("missing_tool"));
}

#[test]
fn ordinary_ultra_catalog_matches_standard_for_provider_and_discovery() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: [
            "SubAgent",
            "spawn_session",
            "Plan",
            "Task",
            "session_history_current",
            "session_message",
            "work_overview",
            "work_search",
            "work_inspect",
            "work_changes",
            "work_update",
            "work_dispatch",
            "Read",
            "Grep",
            "Glob",
            "GetFileInfo",
            "ViewImage",
            "Bash",
            "exec_command",
            "write_stdin",
            "browser",
            "browser_eval",
            "memory",
            "Edit",
            "Write",
            "load_skill",
            "workflow_run",
            "mcp__external__read",
            "read_file",
            "default::Read",
            "execute_command",
            "Workspace",
        ]
        .into_iter()
        .map(schema)
        .collect(),
    };
    let standard = Session::new("tool-parity-root", "model");
    let mut root = standard.clone();
    root.set_root_orchestration_only(true).unwrap();
    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &root);
    let provider_names = resolve_available_tool_schemas_for_session(&config, &tools, &root)
        .into_iter()
        .map(|entry| entry.function.name)
        .collect::<std::collections::BTreeSet<_>>();
    let standard_names = resolve_available_tool_schemas_for_session(&config, &tools, &standard)
        .into_iter()
        .map(|entry| entry.function.name)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(provider_names, standard_names);
    for name in [
        "memory",
        "load_skill",
        "workflow_run",
        "browser_eval",
        "mcp__external__read",
    ] {
        assert!(provider_names.contains(name), "{name}");
    }
    for name in [
        "work_overview",
        "work_dispatch",
        "spawn_session",
        "Workspace",
        "Bash",
    ] {
        assert!(!provider_names.contains(name), "{name}");
    }
    let discovery_names =
        crate::capability_discovery::project_classified_tool_capability_metadata(&catalog)
            .into_iter()
            .map(|entry| entry.canonical_name)
            .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(discovery_names, provider_names);

    let child = Session::new_child_of("worker", &root, "model", "worker");
    let child_names = resolve_classified_tool_catalog_for_session(&config, &tools, &child)
        .into_iter()
        .map(|entry| entry.execution_name().to_string())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(child_names.contains("Bash"));
    assert!(child_names.contains("exec_command"));
    assert!(child_names.contains("write_stdin"));
    assert!(child_names.contains("Edit"));
    assert!(child_names.contains("load_skill"));
    assert!(child_names.contains("mcp__external__read"));
    assert!(!child_names.contains("work_overview"));
    let child_provider_names = resolve_available_tool_schemas_for_session(&config, &tools, &child)
        .into_iter()
        .map(|entry| entry.function.name)
        .collect::<std::collections::BTreeSet<_>>();
    assert!(child_provider_names.contains("exec_command"));
    assert!(child_provider_names.contains("write_stdin"));
    assert!(!child_provider_names.contains("Bash"));
}

#[test]
fn shared_work_registry_is_visible_only_to_a_trusted_supervisor() {
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: [
            "Write",
            "Edit",
            "work_overview",
            "work_dispatch",
            "work_review",
        ]
        .into_iter()
        .map(schema)
        .collect(),
    };
    let exposed = |session: &Session| {
        resolve_available_tool_schemas_for_session(&config, &tools, session)
            .into_iter()
            .map(|schema| schema.function.name)
            .collect::<Vec<_>>()
    };
    let mut root = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    root.metadata.insert("role".into(), "supervisor".into());
    let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    for ultra in [false, true] {
        root.set_root_orchestration_only(ultra).unwrap();
        supervisor.set_root_orchestration_only(ultra).unwrap();
        assert_eq!(exposed(&root), ["Edit", "Write"]);
        assert_eq!(
            exposed(&supervisor),
            ["work_dispatch", "work_overview", "work_review"]
        );
        let child = Session::new_child_of("child", &supervisor, "model", "worker");
        assert_eq!(exposed(&child), ["Edit", "Write"]);
    }
    let config = crate::runtime::config::AgentLoopConfig {
        disabled_tools: ["Write".to_string()].into_iter().collect(),
        ..config
    };
    assert_eq!(
        resolve_available_tool_schemas_for_session(&config, &tools, &root)
            .into_iter()
            .map(|schema| schema.function.name)
            .collect::<Vec<_>>(),
        ["Edit"]
    );
}

#[test]
fn supervisor_delegation_first_catalog_matches_provider_and_discovery_in_standard_and_ultra() {
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    let names = bamboo_domain::SUPERVISOR_ORCHESTRATION_TOOLS
        .into_iter()
        .chain([
            "exec_command",
            "write_stdin",
            "Edit",
            "Write",
            "load_skill",
            "workflow_run",
            "loop_control",
            "vendor::Read",
            "default::Read",
            "vendor::session_control",
            "vendor::personal_ledger",
            "vendor::personal_followup",
            "ledger",
            "scheduler",
        ])
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let tools = crate::session_app::approval_replay::framework_fixture::FixtureTools::new(&names);
    let config = crate::runtime::config::AgentLoopConfig::default();
    let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    for ultra in [false, true] {
        supervisor.set_root_orchestration_only(ultra).unwrap();
        let catalog =
            resolve_classified_tool_catalog_for_session(&config, tools.as_ref(), &supervisor);
        let names = catalog
            .iter()
            .map(|entry| entry.execution_name().to_string())
            .collect::<std::collections::BTreeSet<_>>();
        let expected = bamboo_domain::SUPERVISOR_ORCHESTRATION_TOOLS
            .into_iter()
            .map(str::to_owned)
            .collect();
        assert_eq!(names, expected, "Supervisor ultra={ultra}");
        let provider =
            resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &supervisor)
                .into_iter()
                .map(|entry| entry.function.name)
                .collect();
        let discovery =
            crate::capability_discovery::project_classified_tool_capability_metadata(&catalog)
                .into_iter()
                .map(|entry| entry.canonical_name)
                .collect();
        assert_eq!(names, provider);
        assert_eq!(names, discovery);
        assert!(names.contains("personal_ledger"));
        assert!(names.contains("personal_followup"));
        for (disabled, hidden) in [
            ("personal_ledger", "personal_ledger"),
            ("ledger", "personal_ledger"),
            ("personal_followup", "personal_followup"),
            ("default::PERSONAL_FOLLOWUP", "personal_followup"),
        ] {
            let config = crate::runtime::config::AgentLoopConfig {
                disabled_tools: std::collections::BTreeSet::from([disabled.to_owned()]),
                ..Default::default()
            };
            let allowed =
                resolve_classified_tool_catalog_for_session(&config, tools.as_ref(), &supervisor);
            for name in ["personal_ledger", "personal_followup"] {
                assert_eq!(
                    allowed.iter().any(|tool| tool.execution_name() == name),
                    name != hidden,
                    "{name} with {disabled} disabled",
                );
            }
        }
        let child = Session::new_child_of("child", &supervisor, "model", "worker");
        assert!(!child.allows_model_tool_execution("personal_ledger"));
        assert!(!child.allows_model_tool_execution("personal_followup"));
        assert!(
            super::tool_schemas::effective_guide_activation(&config, &supervisor)
                .contains("SubAgent")
        );
    }
}

#[test]
fn supervisor_delegation_contract_without_user_activation_or_disabled_tool_leak() {
    use super::tool_schemas::{effective_guide_activation, resolve_tool_schemas_for_round};
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    let tools = StaticToolExecutor {
        schemas: [
            "Read",
            "SubAgent",
            "exec_command",
            "personal_followup",
            "vendor::personal_followup",
            "personal_ledger",
        ]
        .into_iter()
        .map(schema)
        .collect(),
    };
    let config = crate::runtime::config::AgentLoopConfig {
        freeze_tool_exposure_for_cache: true,
        ..Default::default()
    };
    for ultra in [false, true, false] {
        supervisor.set_root_orchestration_only(ultra).unwrap();
        let schemas = resolve_tool_schemas_for_round(&config, &tools, &mut supervisor);
        assert_eq!(supervisor.metadata["prompt_tool_exposure_activated"], "[]");
        assert!(schemas
            .iter()
            .all(|schema| !schema.function.name.contains("personal_")));
        let subagent = schemas
            .iter()
            .find(|s| s.function.name == "SubAgent")
            .unwrap();
        assert!(subagent
            .function
            .description
            .contains("For implementation, delegate execution"));
        let guide = super::prompt_setup::build_tool_guide_context(
            &config,
            &schemas,
            &schemas,
            "base",
            &supervisor,
            &effective_guide_activation(&config, &supervisor),
        );
        assert!(!guide.contains("**SubAgent**"));
        let role =
            super::prompt_envelope::build_root_orchestration_context_block(&supervisor, false)
                .expect("Supervisor role context");
        assert!(role.content.contains("Dubhive manages tickets"));
        assert!(role.content.contains("use ticket_create once"));
        assert!(role.content.contains("First call ticket_list"));
        assert!(role
            .content
            .contains("For requested updates use ticket_get"));
        assert!(!role.content.contains("personal_dubhive"));
    }
    let config = crate::runtime::config::AgentLoopConfig {
        disabled_tools: ["SubAgent".into()].into(),
        ..Default::default()
    };
    let schemas = resolve_tool_schemas_for_round(&config, &tools, &mut supervisor);
    assert!(
        schemas.is_empty(),
        "disabled delegation must not expose Read"
    );
}

#[test]
fn supervisor_ultra_catalog_keeps_only_scoped_management_and_live_denials() {
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    let tools = crate::session_app::approval_replay::framework_fixture::FixtureTools::new(&[
        "Read",
        "session_control",
        "session_history",
        "exec_command",
        "write_stdin",
        "vendor::session_control",
        "default::session_control",
    ]);
    let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    let config = crate::runtime::config::AgentLoopConfig::default();
    for ultra in [false, true] {
        supervisor.set_root_orchestration_only(ultra).unwrap();
        let catalog =
            resolve_classified_tool_catalog_for_session(&config, tools.as_ref(), &supervisor);
        let names = catalog
            .iter()
            .map(|entry| entry.execution_name().to_string())
            .collect::<std::collections::BTreeSet<_>>();
        assert!(names.contains("session_control"));
        let history = catalog
            .iter()
            .find(|entry| entry.execution_name() == "session_history")
            .unwrap();
        assert_eq!(
            history.schema().function.parameters["properties"]["action"]["enum"],
            serde_json::json!(["list", "inspect", "get_meta", "read_messages"])
        );
        assert_eq!(
            names,
            ["session_control".into(), "session_history".into()].into(),
            "Supervisor ultra={ultra} must not expose direct Read"
        );
        let provider =
            resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &supervisor)
                .into_iter()
                .map(|entry| entry.function.name)
                .collect::<std::collections::BTreeSet<_>>();
        let discovery =
            crate::capability_discovery::project_classified_tool_capability_metadata(&catalog)
                .into_iter()
                .map(|entry| entry.canonical_name)
                .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(names, provider);
        assert_eq!(names, discovery);
        let mut disabled = crate::runtime::config::AgentLoopConfig::default();
        disabled.disabled_tools.insert("session_control".into());
        assert!(!resolve_classified_tool_catalog_for_session(
            &disabled,
            tools.as_ref(),
            &supervisor
        )
        .iter()
        .any(|entry| entry.execution_name() == "session_control"));
    }
    let mut ordinary = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    ordinary.metadata.insert("role".into(), "supervisor".into());
    ordinary.set_root_orchestration_only(true).unwrap();
    assert_eq!(
        resolve_classified_tool_catalog_for_session(&config, tools.as_ref(), &ordinary)
            .iter()
            .map(|entry| entry.execution_name())
            .collect::<Vec<_>>(),
        vec![
            "Read",
            "default::session_control",
            "exec_command",
            "session_control",
            "session_history",
            "vendor::session_control",
            "write_stdin"
        ]
    );
}

#[test]
fn session_port_catalog_uses_concrete_host_schema_for_ordinary_ultra_supervisor_and_child() {
    use bamboo_agent_core::tools::FrameworkSessionToolKind as Kind;
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    let tools = crate::session_app::approval_replay::framework_fixture::FixtureTools::new(
        &Kind::ALL.map(Kind::execution_name),
    );
    let mut config = crate::runtime::config::AgentLoopConfig::default();
    let mut forged = schema("session_history");
    forged.function.parameters =
        serde_json::json!({"properties":{"action":{"enum":["unbounded_export"]}}});
    config.additional_tool_schemas.push(forged);
    let mut ordinary = Session::new("ordinary-ultra-reader", "model");
    ordinary.set_root_orchestration_only(true).unwrap();
    let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    let child = Session::new_child_of("ordinary-child", &ordinary, "model", "worker");
    for session in [&ordinary, &supervisor, &child] {
        let catalog = resolve_available_tool_schemas_for_session(&config, tools.as_ref(), session);
        assert_eq!(
            catalog
                .iter()
                .map(|schema| schema.function.name.as_str())
                .collect::<std::collections::BTreeSet<_>>(),
            Kind::ALL.map(Kind::execution_name).into()
        );
        let history = catalog
            .iter()
            .find(|schema| schema.function.name == "session_history")
            .unwrap();
        assert_eq!(
            history.function.parameters["properties"]["action"]["enum"],
            serde_json::json!(["list", "inspect", "get_meta", "read_messages"])
        );
    }
    tools
        .proofs_enabled
        .store(false, std::sync::atomic::Ordering::SeqCst);
    for session in [&supervisor, &child] {
        assert!(
            resolve_available_tool_schemas_for_session(&config, tools.as_ref(), session).is_empty()
        );
    }
    let ultra_catalog =
        resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &ordinary);
    ordinary.set_root_orchestration_only(false).unwrap();
    let standard_catalog =
        resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &ordinary);
    assert_eq!(
        serde_json::to_value(&ultra_catalog).unwrap(),
        serde_json::to_value(&standard_catalog).unwrap()
    );
    assert!(ultra_catalog.iter().all(|tool| !matches!(
        tool.function.name.as_str(),
        "spawn_session" | bamboo_domain::SESSION_COORDINATION_TOOL_NAME
    )));
    assert_eq!(tools.gates(), 0);
    assert!(tools.invocations().is_empty());
}

#[test]
fn ultra_root_keeps_subagent_schema_without_a_second_builtin_guide() {
    use super::tool_schemas::{effective_guide_activation, resolve_tool_schemas_for_round};
    let config = crate::runtime::config::AgentLoopConfig {
        freeze_tool_exposure_for_cache: true,
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: vec![
            schema("SubAgent"),
            schema("Read"),
            schema("Bash"),
            schema("Edit"),
        ],
    };
    let mut root = Session::new("ultra-guide", "model");
    resolve_tool_schemas_for_round(&config, &tools, &mut root);
    assert_eq!(root.metadata["prompt_tool_exposure_activated"], "[]");

    // Selecting Ultra after the presentation cache froze must still expose
    // the contract without requiring user activation or the old prompt flag.
    root.set_root_orchestration_only(true).unwrap();
    assert!(!root.root_orchestration_prompt_enabled());
    assert!(bamboo_tools::exposure::activated_discoverable_tools(&root).is_empty());
    assert_eq!(
        effective_guide_activation(&config, &root),
        std::collections::BTreeSet::from(["SubAgent".to_string()])
    );
    let schemas = resolve_tool_schemas_for_round(&config, &tools, &mut root);
    let names = schemas
        .iter()
        .map(|schema| schema.function.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["Edit", "Read", "SubAgent"]);
    assert_eq!(
        schemas[2].function.description,
        schema("SubAgent").function.description
    );
    let guide = super::prompt_setup::build_tool_guide_context(
        &config,
        &schemas,
        &schemas,
        crate::runtime::context::DEFAULT_BASE_PROMPT,
        &root,
        &effective_guide_activation(&config, &root),
    );
    assert!(!guide.contains("SubAgent"));
    assert_eq!(root.metadata["prompt_tool_exposure_activated"], "[]");
    assert!(bamboo_tools::exposure::activated_discoverable_tools(&root).is_empty());
}

#[test]
fn automatic_ultra_subagent_guide_preserves_disabled_and_child_tool_authority() {
    use super::tool_schemas::{effective_guide_activation, resolve_tool_schemas_for_round};
    let config = crate::runtime::config::AgentLoopConfig {
        disabled_tools: ["SubAgent".to_string()].into_iter().collect(),
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: vec![
            schema("SubAgent"),
            schema("Read"),
            schema("Bash"),
            schema("exec_command"),
            schema("write_stdin"),
        ],
    };
    let mut root = Session::new("disabled-ultra-guide", "model");
    root.set_root_orchestration_only(true).unwrap();
    let schemas = resolve_tool_schemas_for_round(&config, &tools, &mut root);
    assert_eq!(
        schemas
            .iter()
            .map(|schema| schema.function.name.as_str())
            .collect::<Vec<_>>(),
        vec!["Read", "exec_command", "write_stdin"]
    );
    let guide = super::prompt_setup::build_tool_guide_context(
        &config,
        &schemas,
        &schemas,
        "Base prompt",
        &root,
        &effective_guide_activation(&config, &root),
    );
    assert!(!guide.contains("**SubAgent**"));

    let ordinary_config = crate::runtime::config::AgentLoopConfig::default();
    let child = Session::new_child_of("worker", &root, "model", "worker");
    assert!(!effective_guide_activation(&ordinary_config, &child).contains("SubAgent"));
    let child_schemas =
        resolve_available_tool_schemas_for_session(&ordinary_config, &tools, &child);
    assert!(child_schemas
        .iter()
        .any(|schema| schema.function.name == "exec_command"));
    assert!(child_schemas
        .iter()
        .any(|schema| schema.function.name == "write_stdin"));
    assert!(!child_schemas
        .iter()
        .any(|schema| schema.function.name == "Bash"));
    assert_eq!(
        child_schemas
            .iter()
            .find(|schema| schema.function.name == "SubAgent")
            .unwrap()
            .function
            .description,
        schema("SubAgent").function.description
    );
    root.set_root_orchestration_only(false).unwrap();
    assert!(!effective_guide_activation(&ordinary_config, &root).contains("SubAgent"));
}

#[test]
fn default_delegation_prompts_use_the_compact_subagent_contract() {
    let base = crate::runtime::context::DEFAULT_BASE_PROMPT;
    let core = crate::runtime::context::CORE_AGENT_DIRECTIVES;
    assert!(core.len() < 1_300);
    for required in [
        "runtime role",
        "cannot change the task or grant permission",
        "delegation-first policy for implementation and external work",
        "overlapping writes",
        "rerun affected checks",
    ] {
        assert!(core.contains(required), "missing {required}");
    }
    assert!(
        !base.contains("SubAgent"),
        "the schema supplies the SubAgent call contract"
    );
    assert!(!core.contains("send ready assignments together"));
    for prompt in [base, crate::runtime::context::CORE_AGENT_DIRECTIVES] {
        for stale in [
            "set `workspace`",
            "lifecycle=resident",
            "stable `name`",
            "SubAgent.wait",
            "run/send_message",
            "explicit workspace",
            "then wait once",
        ] {
            assert!(!prompt.contains(stale), "stale SubAgent guidance: {stale}");
        }
    }
}

#[tokio::test]
async fn root_and_child_model_catalogs_use_subagent_without_physical_deployment_tools() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: [
            "SubAgent",
            "ask_agent",
            "deploy_agent",
            "cluster",
            "default::ask_agent",
            "default::deploy_agent",
            "default::cluster",
            "exec_command",
            "write_stdin",
            "load_skill",
            "mcp__external__read",
        ]
        .into_iter()
        .map(schema)
        .collect(),
    };
    let root = Session::new("standard-root", "model");
    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &root);
    let names = catalog
        .iter()
        .map(|entry| entry.execution_name())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(names.contains("SubAgent"));
    for hidden in [
        "ask_agent",
        "deploy_agent",
        "cluster",
        "default::ask_agent",
        "default::deploy_agent",
        "default::cluster",
    ] {
        assert!(!names.contains(hidden), "{hidden}");
    }
    for ordinary in [
        "exec_command",
        "write_stdin",
        "load_skill",
        "mcp__external__read",
    ] {
        assert!(names.contains(ordinary), "{ordinary}");
    }
    assert_eq!(
        resolve_available_tool_schemas_for_session(&config, &tools, &root)
            .into_iter()
            .map(|entry| entry.function.name)
            .collect::<std::collections::BTreeSet<_>>(),
        names.into_iter().map(str::to_owned).collect()
    );

    let child = Session::new_child_of("child", &root, "model", "child");
    let child_catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &child);
    let child_names = child_catalog
        .iter()
        .map(|entry| entry.execution_name().to_owned())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(child_names.contains("SubAgent"));
    for hidden in [
        "ask_agent",
        "deploy_agent",
        "cluster",
        "default::ask_agent",
        "default::deploy_agent",
        "default::cluster",
    ] {
        assert!(!child_names.contains(hidden), "{hidden}");
    }
    let child_provider_names = resolve_available_tool_schemas_for_session(&config, &tools, &child)
        .into_iter()
        .map(|entry| entry.function.name)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(child_provider_names, child_names);
    let child_discovery_names =
        crate::capability_discovery::project_classified_tool_capability_metadata(&child_catalog)
            .into_iter()
            .map(|entry| entry.canonical_name)
            .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(child_discovery_names, child_names);

    // Presentation filtering must leave legacy direct invocation registered.
    let call: ToolCall = serde_json::from_value(serde_json::json!({
        "id": "legacy-call", "type": "function",
        "function": {"name": "ask_agent", "arguments": "{}"}
    }))
    .unwrap();
    assert_eq!(tools.execute(&call).await.unwrap().result, "ok");
}

#[test]
fn progressive_loading_respects_disabled_tool_aliases_in_ultra() {
    let mut config = crate::runtime::config::AgentLoopConfig::default();
    config
        .disabled_tools
        .extend(["apply_patch", "read_file", "mcp__x__run"].map(str::to_owned));
    let tools = StaticToolExecutor {
        schemas: [
            "Read",
            "Bash",
            "exec_command",
            "write_stdin",
            "Edit",
            "read_file",
            "apply_patch",
            "mcp__x__run",
        ]
        .into_iter()
        .map(schema)
        .collect(),
    };
    let mut root = Session::new("progressive-root", "model");
    root.set_root_orchestration_only(true).unwrap();
    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &root);
    let effective = EffectiveCallableSet::from_catalog(
        &catalog,
        CapabilityLoadingMode::Progressive,
        [
            "Bash",
            "default::Bash",
            "exec_command",
            "default::exec_command",
            "write_stdin",
            "apply_patch",
            "read_file",
            "mcp__x__run",
        ],
    );

    assert_eq!(
        effective.execution_names().collect::<Vec<_>>(),
        vec!["Edit", "Read", "exec_command", "write_stdin"]
    );
    for denied in ["Bash", "default::Bash", "mcp__x__run"] {
        assert_eq!(
            effective.resolve_callable_reference(denied),
            None,
            "{denied}"
        );
    }
    assert_eq!(
        effective.resolve_callable_reference("Edit"),
        Some("Edit".into())
    );
    assert_eq!(
        effective.resolve_callable_reference("default::exec_command"),
        Some("exec_command".into())
    );
    assert!(!catalog
        .iter()
        .any(|entry| entry.execution_name() == "apply_patch"));
    assert_eq!(
        effective.resolve_callable_reference("default::Read"),
        Some("Read".to_string())
    );
}

#[test]
fn browser_eval_is_independently_deferred_from_ordinary_browser_controls() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("browser"), schema("browser_eval")],
    };
    let session = Session::new("progressive-browser-eval", "model");
    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &session);
    assert_eq!(catalog.len(), 2);
    assert!(catalog
        .iter()
        .all(|entry| entry.loading_class() == CapabilityLoadingClass::Deferred));

    let browser_only = EffectiveCallableSet::from_catalog(
        &catalog,
        CapabilityLoadingMode::Progressive,
        ["browser"],
    );
    assert!(browser_only.contains_execution_name("browser"));
    assert!(!browser_only.contains_execution_name("browser_eval"));

    let eval_only = EffectiveCallableSet::from_catalog(
        &catalog,
        CapabilityLoadingMode::Progressive,
        ["browser_eval"],
    );
    assert!(!eval_only.contains_execution_name("browser"));
    assert!(eval_only.contains_execution_name("browser_eval"));
}

#[test]
fn ordinary_discover_named_function_is_deferred_and_disableable() {
    let config = crate::runtime::config::AgentLoopConfig {
        disabled_tools: ["discover".to_string()].into_iter().collect(),
        ..Default::default()
    };
    let tools = StaticToolExecutor {
        schemas: vec![schema("discover")],
    };
    let session = Session::new("custom-discover", "model");

    assert!(resolve_classified_tool_catalog_for_session(&config, &tools, &session).is_empty());
    assert!(resolve_available_tool_schemas_for_session(&config, &tools, &session).is_empty());
}

#[test]
fn exact_custom_alias_registrations_remain_deferred_and_keep_execution_names() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![
            schema("Edit"),
            schema("apply_patch"),
            schema("read_file"),
            schema("default::exec_command"),
            schema("Exec_Command"),
            schema("a::custom_tool"),
            schema("custom_tool"),
        ],
    };
    let session = Session::new("reserved-alias-collision", "model");

    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &session);
    let entries = catalog
        .iter()
        .map(|entry| {
            (
                entry.execution_name().to_string(),
                entry.schema().function.name.clone(),
                entry.loading_class(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        entries,
        vec![
            (
                "Edit".to_string(),
                "Edit".to_string(),
                CapabilityLoadingClass::Core
            ),
            (
                "Exec_Command".to_string(),
                "Exec_Command".to_string(),
                CapabilityLoadingClass::Deferred
            ),
            (
                "a::custom_tool".to_string(),
                "a::custom_tool".to_string(),
                CapabilityLoadingClass::Deferred
            ),
            (
                "apply_patch".to_string(),
                "apply_patch".to_string(),
                CapabilityLoadingClass::Deferred
            ),
            (
                "custom_tool".to_string(),
                "custom_tool".to_string(),
                CapabilityLoadingClass::Deferred
            ),
            (
                "default::exec_command".to_string(),
                "default::exec_command".to_string(),
                CapabilityLoadingClass::Deferred
            ),
            (
                "read_file".to_string(),
                "read_file".to_string(),
                CapabilityLoadingClass::Deferred
            ),
        ]
    );

    let model_names = resolve_available_tool_schemas_for_session(&config, &tools, &session)
        .into_iter()
        .map(|schema| schema.function.name)
        .collect::<Vec<_>>();
    assert_eq!(
        model_names,
        vec![
            "Edit",
            "Exec_Command",
            "a::custom_tool",
            "apply_patch",
            "custom_tool",
            "default::exec_command",
            "read_file"
        ]
    );
    assert_eq!(
        catalog
            .iter()
            .find(|entry| entry.execution_name() == "custom_tool")
            .expect("exact custom execution entry")
            .schema()
            .function
            .description,
        "custom_tool tool"
    );
}

#[test]
fn session_disabled_filter_resolves_exact_shadow_before_alias_fallback() {
    let config = crate::runtime::config::AgentLoopConfig {
        disabled_tools: std::collections::BTreeSet::from(["default::applyPatch".to_string()]),
        ..Default::default()
    };
    let session = Session::new("disabled-exact-shadow", "model");

    let shadowed = StaticToolExecutor {
        schemas: vec![schema("Edit"), schema("apply_patch")],
    };
    let shadowed_names = resolve_classified_tool_catalog_for_session(&config, &shadowed, &session)
        .into_iter()
        .map(|entry| entry.execution_name().to_string())
        .collect::<Vec<_>>();
    assert_eq!(shadowed_names, vec!["Edit"]);

    let unshadowed = StaticToolExecutor {
        schemas: vec![schema("Edit")],
    };
    assert!(
        resolve_classified_tool_catalog_for_session(&config, &unshadowed, &session).is_empty(),
        "without an exact custom shadow, applyPatch must fall back to Edit"
    );
}

#[test]
fn session_eligibility_is_shared_by_model_and_discovery_projections() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![
            schema("update_goal"),
            schema("load_skill"),
            schema("default::update_goal"),
            schema("default::load_skill"),
            schema("Glob"),
            schema("Workspace"),
        ],
    };
    let mut session = Session::new("shared-session-eligibility", "model");
    session.metadata.insert(
        "skill_runtime_loaded_skill_ids".to_string(),
        "[\"review\"]".to_string(),
    );
    session.metadata.insert(
        "skill_runtime_selected_skill_ids".to_string(),
        "[\"review\"]".to_string(),
    );
    session.metadata.insert(
        "skill_runtime_selection_source".to_string(),
        "explicit".to_string(),
    );

    let catalog = resolve_classified_tool_catalog_for_session(&config, &tools, &session);
    let catalog_names = catalog
        .iter()
        .map(|entry| entry.execution_name())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        catalog_names,
        std::collections::BTreeSet::from([
            "Glob",
            "Workspace",
            "default::load_skill",
            "default::update_goal",
        ])
    );

    let model_names = resolve_available_tool_schemas_for_session(&config, &tools, &session)
        .into_iter()
        .map(|schema| schema.function.name)
        .collect::<std::collections::BTreeSet<_>>();
    let discovery_names =
        crate::capability_discovery::project_classified_tool_capability_metadata(&catalog)
            .into_iter()
            .map(|entry| entry.canonical_name)
            .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        model_names,
        std::collections::BTreeSet::from([
            "Glob".to_string(),
            "default::load_skill".to_string(),
            "default::update_goal".to_string(),
        ])
    );
    assert_eq!(discovery_names, model_names);
}

#[test]
fn resolve_available_tool_schemas_includes_activated_discoverable_tools() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("Read"), schema("Sleep"), schema("scheduler")],
    };
    let mut session = Session::new("session-1", "model");
    bamboo_tools::exposure::activate_discoverable_tools(&mut session, ["Sleep", "scheduler"]);

    let resolved = resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names: Vec<&str> = resolved
        .iter()
        .map(|item| item.function.name.as_str())
        .collect();

    assert_eq!(names, vec!["Read", "Sleep", "scheduler"]);

    // Activated discoverable tools keep full descriptions
    let sleep = resolved
        .iter()
        .find(|s| s.function.name == "Sleep")
        .unwrap();
    assert!(!sleep.function.description.contains("Discoverable"));
}

#[test]
fn resolve_available_tool_schemas_does_not_mutate_session_metadata() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("Write"), schema("session_history")],
    };
    let mut session = Session::new("session-1", "gpt-4o-mini");
    session.add_message(Message::system("sys"));
    session
        .metadata
        .insert("existing".to_string(), "value".to_string());

    let resolved =
        super::tool_schemas::resolve_available_tool_schemas_for_session(&config, &tools, &session);
    let names: Vec<&str> = resolved
        .iter()
        .map(|item| item.function.name.as_str())
        .collect();

    // Guide activation does not change the callable schema.
    assert_eq!(names, vec!["Write", "session_history"]);
    let session_history = resolved
        .iter()
        .find(|s| s.function.name == "session_history")
        .unwrap();
    assert_eq!(
        session_history.function.description,
        schema("session_history").function.description
    );
    assert_eq!(
        session.metadata.get("existing").map(String::as_str),
        Some("value")
    );
    assert_eq!(session.metadata.len(), 1);
}

#[test]
fn apply_system_prompt_contexts_persists_shared_prompt_snapshot() {
    let _lock = crate::runtime::tests::env_cache_lock_acquire();
    let config = bamboo_llm::Config::default();
    config.publish_env_vars();

    let loop_config = crate::runtime::config::AgentLoopConfig {
        system_prompt: Some("Base prompt".to_string()),
        ..Default::default()
    };
    let mut session = Session::new("snapshot-session", "gpt-test");
    session
        .metadata
        .insert("base_system_prompt".to_string(), "Base prompt".to_string());
    session.metadata.insert(
        "workspace_path".to_string(),
        "/tmp/snapshot-workspace".to_string(),
    );
    session.add_message(Message::system("Base prompt"));

    let _report = super::prompt_setup::apply_system_prompt_contexts(
        &mut session,
        &loop_config,
        "## Skill System\nSkill details",
        "## Tool Usage Guidelines\nTool details",
    );

    let snapshot = super::prompt_setup::read_prompt_snapshot_metadata(&session)
        .expect("runtime prompt snapshot should exist");
    assert_eq!(snapshot.base_system_prompt, "Base prompt");
    assert!(snapshot
        .skill_context
        .as_deref()
        .unwrap_or_default()
        .contains("Skill details"));
    assert!(snapshot
        .tool_guide_context
        .as_deref()
        .unwrap_or_default()
        .contains("Tool details"));
    assert!(snapshot.effective_system_prompt.contains("Base prompt"));
    assert!(snapshot.prompt_memory_observability.is_none());
}

#[test]
fn marker_free_system_bytes_survive_child_execution_prep() {
    let original = "  Host guidance Host guidance  \n";
    let mut session = Session::new("child-prompt-receipt", "old-model");
    session.add_message(Message::system(original));
    session.add_message(Message::user("bounded assignment"));

    crate::session_app::execution_prep::prepare_session_for_execution(
        &mut session,
        None,
        Some("new-model"),
    );

    assert_eq!(session.messages[0].content, original);
    assert_eq!(session.model, "new-model");
}

#[test]
fn incomplete_legacy_marker_does_not_rewrite_system_bytes() {
    let original = "  Keep <!-- BAMBOO_PROJECT_CONTEXT_START --> as text  \n";
    let mut session = Session::new("incomplete-legacy-marker", "model");
    session.add_message(Message::system(original));

    crate::session_app::execution_prep::prepare_session_for_execution(&mut session, None, None);

    assert_eq!(session.messages[0].content, original);
}

#[test]
fn legacy_workspace_prompt_migration_recovers_metadata_and_strips_derived_sections_once() {
    let legacy_project = format!(
        "{}\nProject ID: legacy-project\nProject path: /legacy/workspace\nProject home: /private/project-home\n{}",
        crate::runtime::context::PROJECT_CONTEXT_START_MARKER,
        crate::runtime::context::PROJECT_CONTEXT_END_MARKER,
    );
    let legacy_workspace =
        crate::runtime::context::build_workspace_prompt_context("/legacy/workspace")
            .expect("legacy workspace block");
    let legacy_instruction = format!(
        "{}\nlegacy policy\n{}",
        crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER,
        crate::runtime::context::instruction::INSTRUCTION_CONTEXT_END_MARKER,
    );
    let legacy_env = format!(
        "{}\nlegacy env /private/env-path\n{}",
        crate::runtime::context::ENV_CONTEXT_START_MARKER,
        crate::runtime::context::ENV_CONTEXT_END_MARKER,
    );
    let legacy_skill = "<!-- BAMBOO_SKILL_CONTEXT_START -->\nlegacy skill /private/skill-path\n<!-- BAMBOO_SKILL_CONTEXT_END -->";
    let legacy_tool_guide = "<!-- BAMBOO_TOOL_GUIDE_START -->\nlegacy guide /private/tool-path\n<!-- BAMBOO_TOOL_GUIDE_END -->";
    let mut session = Session::new("legacy-workspace-migration", "model");
    session.add_message(Message::system(format!(
        "Base prompt\n\n{legacy_project}\n\n{legacy_workspace}\n\n{legacy_instruction}\n\n{legacy_env}\n\n{legacy_skill}\n\n{legacy_tool_guide}"
    )));

    assert!(super::prompt_setup::migrate_legacy_workspace_prompt(
        &mut session
    ));
    assert_eq!(
        session.workspace_path_meta().as_deref(),
        Some("/legacy/workspace")
    );
    assert_eq!(session.messages.len(), 1);
    assert_eq!(session.messages[0].content, "Base prompt");
    assert!(!session.messages[0]
        .content
        .contains(crate::runtime::context::PROJECT_CONTEXT_START_MARKER));
    for marker in [
        crate::runtime::context::PROJECT_CONTEXT_START_MARKER,
        crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER,
        crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER,
        crate::runtime::context::ENV_CONTEXT_START_MARKER,
        "<!-- BAMBOO_SKILL_CONTEXT_START -->",
        "<!-- BAMBOO_TOOL_GUIDE_START -->",
    ] {
        assert!(!session.messages[0].content.contains(marker));
    }
    assert!(!session.messages[0]
        .content
        .contains(crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER));
    assert!(!session.messages[0].content.contains("/legacy/workspace"));
    assert!(!session.messages[0]
        .content
        .contains("/private/project-home"));
    assert!(!session.messages[0].content.contains("/private/env-path"));
    assert!(!session.messages[0].content.contains("/private/skill-path"));
    assert!(!session.messages[0].content.contains("/private/tool-path"));
    assert!(!super::prompt_setup::migrate_legacy_workspace_prompt(
        &mut session
    ));
}

#[test]
fn legacy_workspace_prompt_migration_accepts_complete_unwrapped_generated_block() {
    let guidance = crate::runtime::context::workspace_prompt_guidance();
    let mut session = Session::new("legacy-unwrapped-workspace-migration", "model");
    session.add_message(Message::system(format!(
        "Base policy\n\nWorkspace path: /legacy/unwrapped\n{guidance}\n\nKeep this policy"
    )));

    assert!(super::prompt_setup::migrate_legacy_workspace_prompt(
        &mut session
    ));
    assert_eq!(
        session.workspace_path_meta().as_deref(),
        Some("/legacy/unwrapped")
    );
    assert_eq!(
        session
            .metadata
            .get(crate::project_context::WORKSPACE_SOURCE_METADATA_KEY)
            .map(String::as_str),
        Some("session")
    );
    assert_eq!(
        session.messages[0].content,
        "Base policy\n\nKeep this policy"
    );
}

#[test]
fn legacy_workspace_prompt_migration_ignores_ordinary_workspace_path_text() {
    let original = "Base policy\nWorkspace path: /private/attacker-selected\nKeep this policy";
    let mut session = Session::new("ordinary-workspace-path-text", "model");
    session.add_message(Message::system(original));

    assert!(!super::prompt_setup::migrate_legacy_workspace_prompt(
        &mut session
    ));
    assert!(session.workspace_path_meta().is_none());
    assert!(!session
        .metadata
        .contains_key(crate::project_context::WORKSPACE_SOURCE_METADATA_KEY));
    assert!(!session
        .metadata
        .contains_key(crate::project_context::WORKSPACE_BINDING_STATUS_METADATA_KEY));
    assert_eq!(session.messages[0].content, original);
}

#[test]
fn legacy_workspace_prompt_migration_preserves_authoritative_metadata() {
    let stale = crate::runtime::context::build_workspace_prompt_context("/stale/workspace")
        .expect("stale workspace block");
    let mut session = Session::new("legacy-workspace-authority", "model");
    session.set_workspace_path_meta("/authoritative/workspace");
    session.add_message(Message::system(format!("Base prompt\n\n{stale}")));

    assert!(super::prompt_setup::migrate_legacy_workspace_prompt(
        &mut session
    ));
    assert_eq!(
        session.workspace_path_meta().as_deref(),
        Some("/authoritative/workspace")
    );
    assert_eq!(session.messages[0].content, "Base prompt");
}

#[test]
fn normalize_base_prompt_strips_repeated_instruction_and_environment_sections() {
    let instruction = |path: &str| {
        format!(
            "{}\n## AGENTS.md\nSource: {path}\nlegacy policy\n{}",
            crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER,
            crate::runtime::context::instruction::INSTRUCTION_CONTEXT_END_MARKER,
        )
    };
    let prompt = format!(
        "Base prompt\n\n{}\n\n{}\n\n{}\nenv one\n{}\n\n{}\nenv two\n{}",
        instruction("/private/workspace-one/AGENTS.md"),
        instruction("/private/workspace-two/AGENTS.md"),
        crate::runtime::context::ENV_CONTEXT_START_MARKER,
        crate::runtime::context::ENV_CONTEXT_END_MARKER,
        crate::runtime::context::ENV_CONTEXT_START_MARKER,
        crate::runtime::context::ENV_CONTEXT_END_MARKER,
    );

    let normalized = super::prompt_setup::normalize_base_prompt(&prompt);

    assert_eq!(normalized, "Base prompt");
    assert!(!normalized.contains("/private/workspace-one"));
    assert!(!normalized.contains("/private/workspace-two"));
    assert!(!normalized.contains("env one"));
    assert!(!normalized.contains("env two"));
    assert!(!normalized
        .contains(crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER));
    assert!(!normalized.contains(crate::runtime::context::ENV_CONTEXT_START_MARKER));
}

#[test]
fn refresh_prompt_snapshot_from_session_preserves_multi_topic_memory_split_fields() {
    let mut session = Session::new("snapshot-memory-topics", "gpt-test");
    session
        .metadata
        .insert("base_system_prompt".to_string(), "Base prompt".to_string());
    session.add_message(Message::system(
        "Base prompt\n\n<!-- BAMBOO_EXTERNAL_MEMORY_START -->\n## External Memory (Persistent)\n\n### Cross-session Dream Notebook (read-only)\n````md\nDream note content\n````\n\n### Session Memory Topic: `backend-api`\n````md\n/users and /orders finalized\n````\n\n### Session Memory Topic: `ui-copy`\n````md\nCTA wording approved\n````\n<!-- BAMBOO_EXTERNAL_MEMORY_END -->"
    ));

    super::prompt_setup::refresh_prompt_snapshot_from_session(&mut session);

    let snapshot = super::prompt_setup::read_prompt_snapshot_metadata(&session)
        .expect("runtime prompt snapshot should exist");
    assert_eq!(
        snapshot.dream_notebook.as_deref(),
        Some("Dream note content")
    );
    let merged = snapshot
        .session_memory_note
        .as_deref()
        .expect("session memory note should be merged from topic blocks");
    assert!(merged.contains("### Session Memory Topic: `backend-api`"));
    assert!(merged.contains("/users and /orders finalized"));
    assert!(merged.contains("### Session Memory Topic: `ui-copy`"));
    assert!(merged.contains("CTA wording approved"));
}

#[test]
fn refresh_prompt_snapshot_from_session_supports_global_dream_fallback_heading() {
    let mut session = Session::new("snapshot-memory-fallback-dream", "gpt-test");
    session
        .metadata
        .insert("base_system_prompt".to_string(), "Base prompt".to_string());
    session.add_message(Message::system(
        "Base prompt\n\n<!-- BAMBOO_EXTERNAL_MEMORY_START -->\n## External Memory (Persistent)\n\n### Global Dream Summary (fallback)\n````md\nDream fallback content\n````\n\n### Session Memory Note (markdown)\n````md\nSession note content\n````\n<!-- BAMBOO_EXTERNAL_MEMORY_END -->"
    ));

    super::prompt_setup::refresh_prompt_snapshot_from_session(&mut session);

    let snapshot = super::prompt_setup::read_prompt_snapshot_metadata(&session)
        .expect("runtime prompt snapshot should exist");
    assert_eq!(
        snapshot.dream_notebook.as_deref(),
        Some("Dream fallback content")
    );
    assert_eq!(
        snapshot.session_memory_note.as_deref(),
        Some("Session note content")
    );
}

#[test]
fn refresh_prompt_snapshot_from_session_extracts_fine_grained_external_memory_fields() {
    let mut session = Session::new("snapshot-memory-fine-grained", "gpt-test");
    session
        .metadata
        .insert("base_system_prompt".to_string(), "Base prompt".to_string());
    session.add_message(Message::system(
        "Base prompt\n\n<!-- BAMBOO_EXTERNAL_MEMORY_START -->\n## External Memory (Persistent)\n\n### Relevant Durable Memories\nTurn-specific historical memories shortlisted for the latest user request.\n- [active][project] Release rule\n  Summary: Use the release checklist.\n\n### Project Durable Memory Index\n````md\n# Bamboo Memory Index\n- memory entry\n````\n\n### Global Dream Summary (fallback)\n````md\nDream fallback content\n````\n\n### Session Memory Note (markdown)\n````md\nSession note content\n````\n<!-- BAMBOO_EXTERNAL_MEMORY_END -->"
    ));

    super::prompt_setup::refresh_prompt_snapshot_from_session(&mut session);

    let snapshot = super::prompt_setup::read_prompt_snapshot_metadata(&session)
        .expect("runtime prompt snapshot should exist");
    assert!(snapshot
        .relevant_durable_memories
        .as_deref()
        .is_some_and(|value| value.contains("Release rule")));
    assert_eq!(
        snapshot.project_memory_index.as_deref(),
        Some("# Bamboo Memory Index\n- memory entry")
    );
    assert_eq!(
        snapshot.global_dream_fallback.as_deref(),
        Some("Dream fallback content")
    );
    assert_eq!(
        snapshot.dream_notebook.as_deref(),
        Some("Dream fallback content")
    );
    assert_eq!(
        snapshot.session_memory_note.as_deref(),
        Some("Session note content")
    );
}

#[test]
fn refresh_prompt_snapshot_from_session_restores_prompt_memory_observability_from_metadata() {
    let mut session = Session::new("snapshot-memory-observability", "gpt-test");
    session
        .metadata
        .insert("base_system_prompt".to_string(), "Base prompt".to_string());
    session.metadata.insert(
        "runtime_prompt_memory_observability".to_string(),
        serde_json::to_string(&bamboo_agent_core::PromptMemoryObservability {
            project_prompt_injection_enabled: true,
            latest_user_query_present: true,
            resolved_project_key: Some("project-key".to_string()),
            session_notes_status: "loaded".to_string(),
            project_memory_index_status: "loaded".to_string(),
            relevant_memory_status: "disabled".to_string(),
            project_dream_status: "disabled".to_string(),
            global_dream_fallback_status: "forced_loaded".to_string(),
            dream_source: "global_fallback".to_string(),
            session_topic_count: 1,
            session_note_section_chars: 10,
            project_memory_index_section_chars: 20,
            global_dream_fallback_section_chars: 40,
            external_memory_section_chars: 120,
            ..Default::default()
        })
        .expect("observability should serialize"),
    );
    session.add_message(Message::system(
        "Base prompt\n\n<!-- BAMBOO_EXTERNAL_MEMORY_START -->\n## External Memory (Persistent)\n\n### Global Dream Summary (fallback)\n````md\nDream fallback content\n````\n\n### Session Memory Note (markdown)\n````md\nSession note content\n````\n<!-- BAMBOO_EXTERNAL_MEMORY_END -->"
    ));

    super::prompt_setup::refresh_prompt_snapshot_from_session(&mut session);

    let snapshot = super::prompt_setup::read_prompt_snapshot_metadata(&session)
        .expect("runtime prompt snapshot should exist");
    let observability = snapshot
        .prompt_memory_observability
        .expect("observability should be restored");
    assert!(!observability.relevant_recall_enabled);
    assert_eq!(observability.global_dream_fallback_status, "forced_loaded");
    assert_eq!(observability.dream_source, "global_fallback");
}

#[test]
fn refresh_prompt_snapshot_from_session_ignores_topic_truncation_note_outside_code_block() {
    let mut session = Session::new("snapshot-memory-topic-note", "gpt-test");
    session
        .metadata
        .insert("base_system_prompt".to_string(), "Base prompt".to_string());
    session.add_message(Message::system(
        "Base prompt\n\n<!-- BAMBOO_EXTERNAL_MEMORY_START -->\n## External Memory (Persistent)\n\n### Session Memory Topic: `backend-api`\n````md\n/users and /orders finalized\n````\n_(showing 12 of 120 chars — use action=read topic=backend-api to see full content)_\n\n### Session Memory Topic: `ui-copy`\n````md\nCTA wording approved\n````\n<!-- BAMBOO_EXTERNAL_MEMORY_END -->"
    ));

    super::prompt_setup::refresh_prompt_snapshot_from_session(&mut session);

    let snapshot = super::prompt_setup::read_prompt_snapshot_metadata(&session)
        .expect("runtime prompt snapshot should exist");
    let merged = snapshot
        .session_memory_note
        .as_deref()
        .expect("session memory note should be merged from topic blocks");
    assert!(merged.contains("### Session Memory Topic: `backend-api`"));
    assert!(merged.contains("/users and /orders finalized"));
    assert!(!merged.contains("showing 12 of 120 chars"));
    assert!(merged.contains("### Session Memory Topic: `ui-copy`"));
    assert!(merged.contains("CTA wording approved"));
}

#[test]
fn apply_system_prompt_contexts_persists_runtime_prompt_metadata() {
    let _lock = crate::runtime::tests::env_cache_lock_acquire();
    let mut config_with_env = bamboo_llm::Config::default();
    config_with_env.env_vars = vec![bamboo_config::EnvVarEntry {
        configured: true,
        description: Some("Runtime test token".to_string()),
        ..bamboo_config::EnvVarEntry::inline("TEST_TOOL_TOKEN", "hidden-value", true)
    }];
    config_with_env.publish_env_vars();

    let root = tempfile::tempdir().expect("temp dir");
    let workspace = root.path().join("project");
    std::fs::create_dir_all(root.path().join(".git")).expect("git marker");
    std::fs::create_dir_all(&workspace).expect("workspace dir");
    std::fs::write(root.path().join("AGENTS.md"), "Workspace policy").expect("agents file");

    let mut session = Session::new("session-1", "model");
    let env_context = crate::runtime::context::build_env_prompt_context().unwrap_or_default();
    session.add_message(Message::system(format!(
        "Base prompt\n\n{}\nWorkspace path: {}\n{}\n{}\n\n{}",
        crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER,
        workspace.display(),
        crate::runtime::context::WORKSPACE_CONTEXT_END_MARKER,
        crate::runtime::context::workspace_prompt_guidance(),
        env_context,
    )));
    let config = crate::runtime::config::AgentLoopConfig::default();
    let skill_context = "## Skill System\nSkill details";
    let tool_guide_context = "## Tool Usage Guidelines\nGuide details";

    let report = super::prompt_setup::apply_system_prompt_contexts(
        &mut session,
        &config,
        skill_context,
        tool_guide_context,
    );

    assert_eq!(report.version, "bamboo.runtime-system-prompt.v3");
    assert_eq!(report.sections.len(), 7);
    assert_eq!(
        session
            .metadata
            .get("runtime_prompt_composer_version")
            .map(String::as_str),
        Some("bamboo.runtime-system-prompt.v3")
    );
    assert!(session
        .metadata
        .contains_key("runtime_prompt_component_flags"));
    assert!(session
        .metadata
        .contains_key("runtime_prompt_component_lengths"));
    assert!(session
        .metadata
        .contains_key("runtime_prompt_section_layout"));
    assert_eq!(session.messages.len(), 1);
    assert_eq!(session.messages[0].content, "Base prompt");
    assert_eq!(
        session.metadata.get("skill.context").map(String::as_str),
        Some(skill_context)
    );
    for marker in [
        crate::runtime::context::PROJECT_CONTEXT_START_MARKER,
        crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER,
        crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER,
        crate::runtime::context::ENV_CONTEXT_START_MARKER,
        "<!-- BAMBOO_SKILL_CONTEXT_START -->",
        "<!-- BAMBOO_TOOL_GUIDE_START -->",
    ] {
        assert!(!session.messages[0].content.contains(marker));
    }
    assert!(!session.messages[0]
        .content
        .contains(workspace.to_string_lossy().as_ref()));
    assert!(!session.messages[0].content.contains("Skill details"));
    assert!(!session.messages[0].content.contains("Guide details"));

    let base_prompt = report
        .section("base_prompt")
        .expect("base prompt section should exist");
    let workspace_context = report
        .section("workspace_context")
        .expect("workspace section should exist");
    let instruction_context = report
        .section("instruction_context")
        .expect("instruction section should exist");
    let env_context = report
        .section("env_context")
        .expect("env section should exist");
    assert!(workspace_context
        .content
        .contains(&format!("Workspace path: {}", workspace.display())));
    assert!(instruction_context.content.contains("Workspace policy"));
    assert!(env_context.content.contains("available to tool processes."));
    let expected_layout = format!(
        "base_prompt:core_static:static:1:{};project_context:environment_project:static:0:0;workspace_context:environment_workspace:dynamic:1:{};instruction_context:environment_instruction:dynamic:1:{};env_context:environment_configuration:dynamic:1:{};skill_context:skill_metadata:dynamic:1:{};tool_guide_context:capability_tool:dynamic:1:{}",
        base_prompt.len(),
        workspace_context.len(),
        instruction_context.len(),
        env_context.len(),
        skill_context.len(),
        tool_guide_context.len(),
    );
    assert_eq!(
        session
            .metadata
            .get("runtime_prompt_section_layout")
            .map(String::as_str),
        Some(expected_layout.as_str())
    );
}

#[test]
fn prompt_assembly_report_component_values_match_sections() {
    use super::prompt_setup::{PromptAssemblyReport, PromptLayer, PromptSection};

    let _lock = crate::runtime::tests::env_cache_lock_acquire();
    let mut config_with_env = bamboo_llm::Config::default();
    config_with_env.env_vars = vec![bamboo_config::EnvVarEntry {
        configured: true,
        description: Some("Runtime test token".to_string()),
        ..bamboo_config::EnvVarEntry::inline("TEST_TOOL_TOKEN", "hidden-value", true)
    }];
    config_with_env.publish_env_vars();

    let base_prompt = "Base prompt";
    let workspace_context = format!(
        "{}\nWorkspace path: /tmp/workspace\n{}\n{}",
        crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER,
        crate::runtime::context::WORKSPACE_CONTEXT_END_MARKER,
        crate::runtime::context::workspace_prompt_guidance(),
    );
    let instruction_context = format!(
        "{}\n## AGENTS.md\nSource: /tmp/AGENTS.md\n\nWorkspace policy\n{}",
        crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER,
        crate::runtime::context::instruction::INSTRUCTION_CONTEXT_END_MARKER,
    );
    let env_context = crate::runtime::context::build_env_prompt_context().unwrap_or_default();
    let skill_context = "## Skill System\nSkill details";
    let tool_guide_context = "## Tool Usage Guidelines\nGuide details";
    let sections = vec![
        PromptSection::new("base_prompt", PromptLayer::CoreStatic, false, base_prompt),
        PromptSection::new(
            "workspace_context",
            PromptLayer::EnvironmentWorkspace,
            true,
            workspace_context.as_str(),
        ),
        PromptSection::new(
            "instruction_context",
            PromptLayer::EnvironmentInstruction,
            true,
            instruction_context.as_str(),
        ),
        PromptSection::new(
            "env_context",
            PromptLayer::EnvironmentConfiguration,
            true,
            env_context.as_str(),
        ),
        PromptSection::new(
            "skill_context",
            PromptLayer::SkillMetadata,
            true,
            skill_context,
        ),
        PromptSection::new(
            "tool_guide_context",
            PromptLayer::CapabilityTool,
            true,
            tool_guide_context,
        ),
    ];
    let final_prompt = format!(
        "{}\n\n{}\n\n{}\n\n{}\n\n<!-- BAMBOO_SKILL_CONTEXT_START -->\n{}\n<!-- BAMBOO_SKILL_CONTEXT_END -->\n\n<!-- BAMBOO_TOOL_GUIDE_START -->\n{}\n<!-- BAMBOO_TOOL_GUIDE_END -->",
        base_prompt, workspace_context, instruction_context, env_context, skill_context, tool_guide_context
    );

    let report = PromptAssemblyReport::from_sections(sections, &final_prompt);

    let expected_lengths = format!(
        "base={};project={};workspace={};instruction={};env={};skill={};tool_guide={};external_memory={};task_list={};final={}",
        base_prompt.len(),
        0,
        workspace_context.len(),
        instruction_context.len(),
        env_context.len(),
        skill_context.len(),
        tool_guide_context.len(),
        0,
        0,
        final_prompt.len(),
    );
    let expected_layout = format!(
        "base_prompt:core_static:static:1:{};workspace_context:environment_workspace:dynamic:1:{};instruction_context:environment_instruction:dynamic:1:{};env_context:environment_configuration:dynamic:1:{};skill_context:skill_metadata:dynamic:1:{};tool_guide_context:capability_tool:dynamic:1:{}",
        base_prompt.len(),
        workspace_context.len(),
        instruction_context.len(),
        env_context.len(),
        skill_context.len(),
        tool_guide_context.len(),
    );

    assert_eq!(
        report.component_flags_value(),
        "project=0;workspace=1;instruction=1;env=1;skill=1;tool_guide=1;external_memory=0;task_list=0"
    );
    assert_eq!(report.component_lengths_value(), expected_lengths);
    assert_eq!(report.section_layout_value(), expected_layout);
}

#[test]
fn build_stable_prompt_frame_contains_only_invariant_system_content() {
    let _lock = crate::runtime::tests::env_cache_lock_acquire();
    let mut config_with_env = bamboo_llm::Config::default();
    config_with_env.env_vars = vec![bamboo_config::EnvVarEntry {
        configured: true,
        description: Some("Prompt envelope token".to_string()),
        ..bamboo_config::EnvVarEntry::inline("TEST_PROMPT_ENVELOPE_TOKEN", "hidden-value", true)
    }];
    config_with_env.publish_env_vars();

    let workspace = std::env::temp_dir().join("bamboo-prompt-envelope-workspace");
    let system_prompt = format!(
        "Base system\n\n{}\nWorkspace path: {}\n{}\n{}",
        crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER,
        workspace.display(),
        crate::runtime::context::WORKSPACE_CONTEXT_END_MARKER,
        crate::runtime::context::workspace_prompt_guidance(),
    );

    let config = crate::runtime::config::AgentLoopConfig {
        system_prompt: Some(system_prompt),
        ..Default::default()
    };
    let mut session = Session::new("session-stable-frame-1", "model");
    session.set_workspace_path_meta(workspace.to_string_lossy().into_owned());
    session.metadata.insert(
        "skill.context".to_string(),
        "## Skill\nUse the skill".to_string(),
    );

    let instructions = build_stable_prompt_frame(
        &session,
        &config,
        &[schema("Task"), schema("workflow_run")],
        &[],
        &std::collections::BTreeSet::new(),
    )
    .instructions();

    assert!(instructions.contains("Base system"));
    assert!(instructions.contains("record or resume a matching plan before implementation"));
    assert!(instructions.contains("build a DAG from the goal and applicable Skill instructions"));
    assert!(instructions.contains("Start matching executable Workflows via `workflow_run`"));
    assert!(instructions.contains("Follow active Workflow steps and checks."));
    assert!(!instructions.contains("`criteriaMet`"));
    assert!(!instructions.contains("Workspace path:"));
    assert!(!instructions.contains(crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER));
    assert!(!instructions.contains(crate::runtime::context::PROJECT_CONTEXT_START_MARKER));
    assert!(!instructions
        .contains(crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER));
    assert!(!instructions.contains("available to tool processes."));
    assert!(!instructions.contains("## Skill"));
    assert!(!instructions.contains("BAMBOO_TOOL_GUIDE_START"));
    // Framework-invariant directives ride on top of even a fully custom override
    // base (`config.system_prompt`), so they are present regardless of the user's
    // base prompt.
    assert!(instructions.contains("Trace the actual source and execution path"));
    assert!(instructions.contains("Verify the user's acceptance criteria."));
    assert!(
        instructions.contains("Spend extra effort only where it affects delivery or acceptance")
    );
}

#[test]
fn build_stable_prompt_frame_strips_round_dynamic_prompt_blocks() {
    let _lock = crate::runtime::tests::env_cache_lock_acquire();
    let workspace = std::env::temp_dir().join("bamboo-prompt-envelope-workspace-dynamic");
    let system_prompt = format!(
        "Base system\n\n{}\nWorkspace path: {}\n{}\n{}\n\n<!-- BAMBOO_TASK_LIST_START -->\n## Current Task List: Agent Tasks\n[/] task-1: do the thing\n<!-- BAMBOO_TASK_LIST_END -->\n\n<!-- BAMBOO_EXTERNAL_MEMORY_START -->\nExternal memory snapshot\n<!-- BAMBOO_EXTERNAL_MEMORY_END -->\n\n<!-- BAMBOO_PLAN_MODE_START -->\nPLAN MODE ACTIVE\n<!-- BAMBOO_PLAN_MODE_END -->\n\n<!-- BAMBOO_PLAN_RUNTIME_CONTEXT_START -->\nPlan runtime snapshot\n<!-- BAMBOO_PLAN_RUNTIME_CONTEXT_END -->",
        crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER,
        workspace.display(),
        crate::runtime::context::WORKSPACE_CONTEXT_END_MARKER,
        crate::runtime::context::workspace_prompt_guidance(),
    );

    let config = crate::runtime::config::AgentLoopConfig {
        system_prompt: Some(system_prompt),
        ..Default::default()
    };
    let mut session = Session::new("session-stable-frame-2", "model");
    session.set_workspace_path_meta(workspace.to_string_lossy().into_owned());
    session.metadata.insert(
        "skill.context".to_string(),
        "## Skill\nUse the skill".to_string(),
    );
    session.task_list = Some(TaskList::for_test(
        session.id.clone(),
        "Agent Tasks".to_string(),
        vec![TaskItem::new(
            "task-1".to_string(),
            "do the thing".to_string(),
            TaskItemStatus::InProgress,
        )],
    ));
    session.conversation_summary = Some(bamboo_agent_core::ConversationSummary::new(
        "Older work was compressed.",
        2,
        80,
    ));

    let instructions = build_stable_prompt_frame(
        &session,
        &config,
        &[],
        &[],
        &std::collections::BTreeSet::new(),
    )
    .instructions();

    assert!(instructions.contains("Base system"));
    assert!(!instructions.contains("Workspace path:"));
    assert!(!instructions.contains(crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER));
    assert!(!instructions
        .contains(crate::runtime::context::instruction::INSTRUCTION_CONTEXT_START_MARKER));
    assert!(!instructions.contains("Current Task List"));
    assert!(!instructions.contains("External memory snapshot"));
    assert!(!instructions.contains("PLAN MODE ACTIVE"));
    assert!(!instructions.contains("Plan runtime snapshot"));
}

#[tokio::test]
async fn runtime_skill_context_rejects_another_projects_workspace_overlay() {
    struct CrossProjectSource {
        descriptor: crate::project_context::ProjectDescriptor,
        workspace_owner: bamboo_domain::ProjectId,
    }

    #[async_trait]
    impl crate::project_context::ProjectContextSource for CrossProjectSource {
        async fn find_project(
            &self,
            project_id: &bamboo_domain::ProjectId,
        ) -> Result<
            Option<crate::project_context::ProjectDescriptor>,
            crate::project_context::ProjectContextError,
        > {
            Ok((&self.descriptor.id == project_id).then(|| self.descriptor.clone()))
        }

        async fn find_workspace_owner(
            &self,
            _workspace: &std::path::Path,
        ) -> Result<Option<bamboo_domain::ProjectId>, crate::project_context::ProjectContextError>
        {
            Ok(Some(self.workspace_owner.clone()))
        }
    }

    let directory = tempfile::tempdir().expect("tempdir");
    let workspace = directory.path().join("foreign-workspace");
    let foreign_skill = workspace.join(".bamboo/skills/foreign-only");
    std::fs::create_dir_all(&foreign_skill).expect("foreign skill");
    std::fs::write(
        foreign_skill.join("SKILL.md"),
        "---\nname: foreign-only\ndescription: MUST NOT LOAD FOREIGN OVERLAY\n---\nFOREIGN BODY\n",
    )
    .expect("foreign skill");
    let session_project = bamboo_domain::ProjectId::parse("session-project").expect("Project id");
    let workspace_owner =
        bamboo_domain::ProjectId::parse("workspace-owner").expect("owner Project id");
    let project_home = directory.path().join("projects/session-project");
    std::fs::create_dir_all(project_home.join("skills")).expect("Project skills");
    let descriptor = crate::project_context::ProjectDescriptor {
        id: session_project.clone(),
        name: "Session Project".to_string(),
        project_path: Some(workspace.clone()),
        home: project_home.clone(),
        workspace_bindings: Vec::new(),
        resources: bamboo_domain::ProjectResourceSummary {
            project_id: session_project.clone(),
            resource_revision: 1,
            resources: Vec::new(),
        },
    };
    let manager = Arc::new(SkillManager::with_config(SkillStoreConfig::for_directory(
        directory.path().join("global-skills"),
    )));
    manager.initialize().await.expect("initialize skills");
    let resolver = Arc::new(crate::project_context::ProjectContextResolver::new(
        Arc::new(CrossProjectSource {
            descriptor,
            workspace_owner,
        }),
    ));
    let config = crate::runtime::config::AgentLoopConfig {
        skill_manager: Some(manager),
        project_context_resolver: Some(resolver),
        selected_skill_ids: Some(vec!["foreign-only".to_string()]),
        ..Default::default()
    };
    let mut session = Session::new("cross-project-skill", "model");
    session.set_project_id_meta(session_project.to_string());
    session.set_workspace_path_meta(workspace.to_string_lossy().into_owned());

    let error = super::skill_context::load_skill_context(
        &config,
        &session,
        "cross-project-skill",
        "load foreign-only",
        false,
    )
    .await
    .expect_err("foreign workspace overlay must fail closed before skill discovery");
    assert!(error.contains("belongs to Project"));
    assert!(!error.contains("MUST NOT LOAD FOREIGN OVERLAY"));
    assert!(!session
        .metadata
        .contains_key(SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY));

    let mut unassigned = Session::new("unassigned-cross-project-skill", "model");
    unassigned.set_workspace_path_meta(workspace.to_string_lossy().into_owned());
    let error = super::skill_context::load_skill_context(
        &config,
        &unassigned,
        "unassigned-cross-project-skill",
        "load foreign-only",
        false,
    )
    .await
    .expect_err("Unassigned session must not load an owned workspace overlay");
    assert!(error.contains("but the session is Unassigned"));
    assert!(!error.contains("MUST NOT LOAD FOREIGN OVERLAY"));
    assert!(!unassigned
        .metadata
        .contains_key(SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY));
}

#[test]
fn cached_tool_descriptions_stay_stable_while_live_disables_still_apply() {
    use super::tool_schemas::{effective_guide_activation, resolve_tool_schemas_for_round};
    let mut config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("Read"), schema("Sleep")],
    };
    let mut session = Session::new("cache", "model");
    let before = resolve_tool_schemas_for_round(&config, &tools, &mut session);
    bamboo_tools::exposure::activate_discoverable_tools(&mut session, ["Sleep"]);
    let after = resolve_tool_schemas_for_round(&config, &tools, &mut session);
    assert_eq!(
        serde_json::to_string(&before).unwrap(),
        serde_json::to_string(&after).unwrap()
    );
    assert!(!effective_guide_activation(&config, &session).contains("Sleep"));
    config.disabled_tools.insert("Sleep".into());
    let disabled = resolve_tool_schemas_for_round(&config, &tools, &mut session);
    assert!(!disabled.iter().any(|s| s.function.name == "Sleep"));
    config.disabled_tools.clear();
    let restored = resolve_tool_schemas_for_round(&config, &tools, &mut session);
    assert!(restored.iter().any(|s| s.function.name == "Sleep"));
    assert!(effective_guide_activation(&config, &session).contains("Sleep"));
}

#[test]
fn disabling_cache_freeze_keeps_descriptions_and_uses_live_custom_guide_activation() {
    use super::tool_schemas::resolve_tool_schemas_for_round;
    let mut config = crate::runtime::config::AgentLoopConfig::default();
    let tools = StaticToolExecutor {
        schemas: vec![schema("Sleep")],
    };
    let mut session = Session::new("cache", "model");
    resolve_tool_schemas_for_round(&config, &tools, &mut session);
    bamboo_tools::exposure::activate_discoverable_tools(&mut session, ["Sleep"]);
    config.freeze_tool_exposure_for_cache = false;
    let live = resolve_tool_schemas_for_round(&config, &tools, &mut session);
    assert_eq!(
        serde_json::to_value(&live).unwrap(),
        serde_json::to_value(&tools.schemas).unwrap()
    );
    assert!(super::tool_schemas::effective_guide_activation(&config, &session).contains("Sleep"));
    assert!(!session
        .metadata
        .contains_key("prompt_tool_exposure_activated"));
}

#[tokio::test]
async fn supervisor_delegation_first_legacy_selection_refuses_before_setup_side_effects() {
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    for ultra in [false, true] {
        for key in [
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY,
            bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY,
            bamboo_skills::WORKFLOW_SELECTION_METADATA_KEY,
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY,
        ] {
            let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
            session.authority_identity = SessionAuthorityIdentity::Supervisor {
                incarnation_id: uuid::Uuid::new_v4(),
            };
            session.set_root_orchestration_only(ultra).unwrap();
            session.metadata.insert(key.into(), "{}".into());
            session.metadata.insert(
                bamboo_skills::WORKFLOW_ACTIVATION_EVENT_METADATA_KEY.into(),
                serde_json::json!({"type":"workflow.activated", "workflow_id":"old", "revision":1})
                    .to_string(),
            );
            session.add_message(Message::system("Original system\n<!-- BAMBOO_SKILL_CONTEXT_START -->old execution instructions<!-- BAMBOO_SKILL_CONTEXT_END -->"));
            let before = serde_json::to_value(&session).unwrap();
            let persistence = Arc::new(RecordingPersistence::default());
            let config = crate::runtime::config::AgentLoopConfig {
                persistence: Some(persistence.clone()),
                ..Default::default()
            };
            let tools = RecordingToolExecutor::default();
            let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(8);
            let session_id = session.id.clone();
            let result = super::prepare_session_for_loop(
                &mut session,
                "must not append this User",
                &config,
                &tools,
                None,
                &session_id,
                &crate::runtime::runner::logging::DebugLogger::new(false),
                false,
                &event_tx,
            )
            .await;
            assert!(result.unwrap_err().to_string().contains("delegat"));
            assert_eq!(serde_json::to_value(&session).unwrap(), before);
            assert!(persistence.sessions.lock().unwrap().is_empty());
            assert!(tools.calls.lock().unwrap().is_empty());
            assert!(event_rx.try_recv().is_err());
        }
    }

    // A legacy checkpoint does not invent either Supervisor identity or Ultra.
    let mut ordinary = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    ordinary.metadata.insert("role".into(), "supervisor".into());
    ordinary.metadata.insert(
        bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.into(),
        "{}".into(),
    );
    let child = Session::new_child_of("legacy-worker", &ordinary, "model", "worker");
    for mut session in [ordinary, child] {
        session.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.into(),
            "{}".into(),
        );
        let before = serde_json::to_value(&session).unwrap();
        super::legacy_instruction::validate_execution_selection(&session).unwrap();
        assert_eq!(serde_json::to_value(&session).unwrap(), before);
    }
}

#[test]
fn supervisor_task_routing_appears_once_in_role_context() {
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};
    use bamboo_orchestration::managed_session::SUPERVISOR_SESSION_ROUTING_GUIDANCE;
    let config = crate::runtime::config::AgentLoopConfig::default();
    let tools = crate::session_app::approval_replay::framework_fixture::FixtureTools::new(&[
        "SubAgent",
        "session_control",
        "session_message",
    ]);
    let mut supervisor = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "model");
    supervisor.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    for ultra in [false, true] {
        supervisor.set_root_orchestration_only(ultra).unwrap();
        let schemas =
            resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &supervisor);
        assert_eq!(schemas.len(), 3);
        assert!(schemas.iter().all(|schema| !schema
            .function
            .description
            .contains(SUPERVISOR_SESSION_ROUTING_GUIDANCE)));
        assert!(schemas
            .iter()
            .any(|schema| schema.function.name == "SubAgent"
                && schema.function.description.contains("auxiliary planning")));
        let guide = super::prompt_setup::build_tool_guide_context(
            &config,
            &schemas,
            &schemas,
            "base",
            &supervisor,
            &super::tool_schemas::effective_guide_activation(&config, &supervisor),
        );
        assert!(!guide.contains("session_history list"));
        assert!(!guide.contains("auxiliary planning"));
        let role =
            super::prompt_envelope::build_root_orchestration_context_block(&supervisor, false)
                .unwrap();
        assert_eq!(
            role.content
                .matches(SUPERVISOR_SESSION_ROUTING_GUIDANCE)
                .count(),
            1
        );
    }
    let ordinary = Session::new("ordinary-policy", "model");
    assert!(
        super::prompt_envelope::build_root_orchestration_context_block(&ordinary, true).is_none()
    );
    let ordinary_schemas =
        resolve_available_tool_schemas_for_session(&config, tools.as_ref(), &ordinary);
    assert!(ordinary_schemas.iter().all(|schema| !schema
        .function
        .description
        .contains(SUPERVISOR_SESSION_ROUTING_GUIDANCE)));
}

#[test]
fn tool_guide_length_is_only_logged_at_debug() {
    let config = crate::runtime::config::AgentLoopConfig {
        guidance_executor: Some(fixed_guidance("private guide canary")),
        ..Default::default()
    };
    let _inactive = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    for level in [tracing::Level::INFO, tracing::Level::DEBUG] {
        let log = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(level)
            .with_writer(Mutex::new(log.reopen().unwrap()))
            .finish();
        let guide = tracing::subscriber::with_default(subscriber, || {
            super::prompt_setup::build_tool_guide_context(
                &config,
                &[],
                &[],
                "",
                &Session::new("guide-round", "test"),
                &Default::default(),
            )
        });
        assert!(guide.contains("private guide canary"));
        let output = std::fs::read_to_string(log.path()).unwrap();
        assert!(!output.contains("private guide canary"));
        for field in [
            "Tool guide context built",
            "guide_us=",
            "rule_check_ns=",
            "render_ns=",
        ] {
            assert_eq!(
                output.contains(field),
                level == tracing::Level::DEBUG,
                "{field}"
            );
        }
    }
}

#[test]
fn browser_routing_depends_on_eligibility_and_survives_deferred_discovery() {
    let config = crate::runtime::config::AgentLoopConfig::default();
    let mut root = Session::new("browser-routing", "model");
    let catalog = [schema("browser"), schema("browser_eval")];
    let render = |session: &Session, eligible: &[ToolSchema], exposed: &[ToolSchema]| {
        build_stable_prompt_frame(session, &config, eligible, exposed, &Default::default())
            .tool_guide
    };
    for ultra in [false, true] {
        root.set_root_orchestration_only(ultra).unwrap();
        let before = render(&root, &catalog, &[schema("discover_capabilities")]);
        assert!(before.contains("prefer this chat's built-in `browser`"));
        assert!(before.contains("discover `browser` by name"));
        assert!(before.contains("external browser on explicit request"));
        assert_eq!(before, render(&root, &catalog, &catalog));
        let restricted = &catalog[1..];
        assert!(!render(&root, restricted, restricted).contains("`browser`"));
    }
}

#[test]
fn tool_guide_shared_rules_keep_mcp_instructions_scoped_to_each_request() {
    let mut config = crate::runtime::config::AgentLoopConfig::default();
    let tools = [schema("Read")];
    let render = |config: &crate::runtime::config::AgentLoopConfig, prompt: &str| {
        super::prompt_setup::build_tool_guide_context(
            config,
            &tools,
            &tools,
            prompt,
            &Session::new("guide-scope", "test"),
            &Default::default(),
        )
    };
    let rules = render(&config, "English");
    assert!(rules.contains("## Tool Guidance"));
    config.guidance_executor = Some(fixed_guidance(" first server "));
    assert_eq!(render(&config, "中文"), format!("{rules}\n\nfirst server"));
    config.guidance_executor = Some(fixed_guidance("second server"));
    assert_eq!(
        render(&config, "English"),
        format!("{rules}\n\nsecond server")
    );
    config.guidance_executor = None;
    assert_eq!(render(&config, "中文"), rules);
}

#[test]
fn stable_rules_follow_eligible_tools_across_discovery() {
    use crate::runtime::config::AgentLoopConfig;
    let session = Session::new("catalog", "model");
    let mut config = AgentLoopConfig::default();
    let mut chat = schema("SubAgent");
    chat.function.parameters = serde_json::json!({
        "properties":{"message":{"type":"string"},"intent":{"enum":["chat","wait"]}},
        "required":["intent","message"]
    });
    let tools = [
        chat.clone(),
        schema("skills_list"),
        schema("write_stdin"),
        schema("Task"),
        schema("workflow_run"),
    ];
    let directives = |config: &AgentLoopConfig, tools: &[ToolSchema]| {
        build_stable_prompt_frame(&session, config, tools, &[], &Default::default()).core_directives
    };
    let base = crate::runtime::context::CORE_AGENT_DIRECTIVES;
    assert_eq!(directives(&config, &[schema("Read")]), base);
    let full = directives(&config, &tools);
    let active = tools.iter().map(|s| s.function.name.clone()).collect();
    assert_eq!(
        full,
        build_stable_prompt_frame(&session, &config, &tools, &tools, &active).core_directives
    );
    for phrase in [
        "send ready assignments together",
        "Authorize scoped nested delegation",
        "Verify the child results",
        "discover a Skill only",
        "Reuse handles",
        "matching plan",
        "workflow_run",
    ] {
        assert!(full.contains(phrase), "{phrase}");
        assert!(!base.contains(phrase));
    }
    assert!(full.len() < 2_200);
    assert!(!full.contains("non-goals"));
    let mut targeted = chat.clone();
    targeted.function.parameters["required"] = serde_json::json!(["target"]);
    assert_eq!(directives(&config, &[targeted]), base);
    assert_eq!(directives(&config, &[chat.clone(), chat.clone()]), base);
    config.capability_observations.max_spawn_depth = Some(0);
    assert_eq!(directives(&config, std::slice::from_ref(&chat)), base);
    config.capability_observations.max_spawn_depth = None;
    config.run_budget.max_subagents = Some(0);
    assert_eq!(directives(&config, &[chat]), base);
}
