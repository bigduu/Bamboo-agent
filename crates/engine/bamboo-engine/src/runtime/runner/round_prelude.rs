//! Shared round prelude for the lifecycle adapter and main pipeline.
//! Durable input admission and cancellation checks happen before prompt context.

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::runtime::config::AgentLoopConfig;
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::tools::ToolExecutor;
use bamboo_agent_core::{AgentError, AgentEvent, Message, Role, Session};
use bamboo_domain::AgentRuntimeState;
use bamboo_metrics::MetricsCollector;

use super::prompt_context::{
    refresh_external_memory_context, PromptMemoryExposureProvenance,
    PROMPT_MEMORY_OBSERVABILITY_KEY,
};
use super::session_setup::prompt_setup::{persist_prompt_snapshot_metadata, PromptAssemblyReport};
use bamboo_agent_core::PromptSnapshot;

/// Round-prelude frame bundling per-round identification and observability
/// parameters.  Passed into [`prepare_round`] to keep its parameter count
/// below the clippy threshold.
pub(crate) struct RoundPreludeFrame<'a> {
    pub execution_id: &'a str,
    pub round: usize,
    /// Round cap; `None` = unlimited. Logging surfaces it as `null`.
    pub max_rounds: Option<usize>,
    pub debug_enabled: bool,
    pub cancel_token: &'a CancellationToken,
    pub metrics_collector: Option<&'a MetricsCollector>,
    pub session_id: &'a str,
    pub model_name: &'a str,
}

// ---- prompt_updates functions ----

const RUNTIME_PROMPT_FLAGS_KEY: &str = "runtime_prompt_component_flags";
const RUNTIME_PROMPT_LENGTHS_KEY: &str = "runtime_prompt_component_lengths";
const RUNTIME_PROMPT_SECTION_LAYOUT_KEY: &str = "runtime_prompt_section_layout";

pub(crate) async fn refresh_round_prompt_context(
    session: &mut Session,
    prompt_memory_flags: crate::runtime::config::PromptMemoryFlags,
    project_context_resolver: Option<&crate::project_context::ProjectContextResolver>,
    app_data_dir: Option<&std::path::Path>,
    project_dream_store: Option<&bamboo_memory::memory_store::MemoryStore>,
    storage: Option<&dyn bamboo_agent_core::storage::Storage>,
) -> Result<PromptMemoryExposureProvenance, AgentError> {
    refresh_project_context(session, project_context_resolver).await?;
    let prompt_memory_exposure = refresh_external_memory_context(
        session,
        prompt_memory_flags,
        project_context_resolver,
        app_data_dir,
        project_dream_store,
        storage,
    )
    .await;
    // Task list, goal, plan-mode, and plan-runtime context are NOT injected into
    // the system message — they are built as dedicated volatile blocks directly
    // from session state during request assembly (cache-stable system prefix).

    let session_id = session.id.clone();
    let prompt_for_metadata = session
        .messages
        .iter_mut()
        .find(|message| matches!(message.role, Role::System))
        .map(|system_message| system_message.content.clone());

    if let Some(prompt) = prompt_for_metadata {
        persist_round_prompt_metadata(session, &prompt);
        log_round_prompt_refresh_summary(session_id.as_str(), &prompt);
    }
    Ok(prompt_memory_exposure)
}

async fn refresh_project_context(
    session: &mut Session,
    resolver: Option<&crate::project_context::ProjectContextResolver>,
) -> Result<(), AgentError> {
    let Some(resolver) = resolver else {
        return Ok(());
    };
    resolver
        .refresh_session_prompt(session)
        .await
        .map(|_| ())
        .map_err(|error| AgentError::ProjectContext(error.to_string()))
}

/// Refresh the durable turn boundary before deriving any prompt context.
///
/// The main pipeline and lifecycle adapter admit current input before rebuilding
/// Project, ledger and context-usage information for the next request.
pub(crate) async fn refresh_round_boundary_and_prompt_context(
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    config: &AgentLoopConfig,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    cancel_token: &CancellationToken,
    metrics_collector: Option<&MetricsCollector>,
) -> Result<PromptMemoryExposureProvenance, AgentError> {
    refresh_round_boundary_inner(
        session,
        runtime_state,
        config,
        event_tx,
        cancel_token,
        metrics_collector,
        None,
    )
    .await
    .map(|(memory, _, _)| memory)
}

pub(crate) async fn refresh_round_boundary_with_observation(
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    config: &AgentLoopConfig,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    cancel_token: &CancellationToken,
    metrics_collector: Option<&MetricsCollector>,
    execution_id: &str,
    continuing_run: bool,
) -> Result<
    (
        PromptMemoryExposureProvenance,
        crate::runtime::managers::lifecycle::InputObservation,
        Vec<Message>,
    ),
    AgentError,
> {
    bamboo_domain::future::boxed_for_debug(|| {
        refresh_round_boundary_inner(
            session,
            runtime_state,
            config,
            event_tx,
            cancel_token,
            metrics_collector,
            Some((execution_id, continuing_run)),
        )
    })
    .await
}

async fn refresh_round_boundary_inner(
    session: &mut Session,
    runtime_state: &mut AgentRuntimeState,
    config: &AgentLoopConfig,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    cancel_token: &CancellationToken,
    metrics_collector: Option<&MetricsCollector>,
    observation_target: Option<(&str, bool)>,
) -> Result<
    (
        PromptMemoryExposureProvenance,
        crate::runtime::managers::lifecycle::InputObservation,
        Vec<Message>,
    ),
    AgentError,
> {
    let started = std::time::Instant::now();
    let execution_id = observation_target.map(|(execution_id, _)| execution_id);
    if let Some(notifications) = config.session_activation_notifications.as_ref() {
        let mut receiver = notifications.lock();
        if receiver.has_changed().unwrap_or(false) {
            let generation = *receiver.borrow_and_update();
            tracing::debug!(
                session_id = %session.id,
                generation,
                "active loop consumed SessionInbox wake notification at safe boundary"
            );
        }
    }

    // The registered Host may need its original persistence adapter to adopt a
    // committed Workspace. Do this before taking the round's bounded Inbox
    // observation: a checkpoint must not add inputs after that snapshot.
    if let (Some(host), Some(execution_id)) =
        (config.workspace_execution_host.as_ref(), execution_id)
    {
        ensure_not_cancelled(
            cancel_token,
            metrics_collector,
            &session.id,
            session.messages.len(),
        )?;
        let persistence = config.persistence.as_ref().ok_or_else(|| {
            AgentError::Tool("Workspace adoption has no execution persistence".into())
        })?;
        host.refresh_runtime_scope(session, execution_id, persistence)
            .await?;
    }
    if let (Some(host), Some(execution_id)) =
        (config.sdk_skill_execution_host.as_ref(), execution_id)
    {
        ensure_not_cancelled(
            cancel_token,
            metrics_collector,
            &session.id,
            session.messages.len(),
        )?;
        host.refresh_runtime_scope(session, execution_id).await?;
    }

    let hosts = started.elapsed();
    if matches!(observation_target, Some((_, false))) && !cancel_token.is_cancelled() {
        observe_publishing_sibling(session, config, cancel_token).await;
    }
    let observed = match observation_target {
        Some((execution_id, true)) => {
            super::state_bridge::refresh_bound_root_turn(session, config, execution_id).await?
        }
        _ => None,
    };
    let authority_checked = observed.as_ref().is_some_and(|turn| turn.authority_checked);
    // Keep the Work Inbox out of MCP, startup, Loop controls and all
    // generic consumers. Only the provider boundary selects its peer view.
    let turn_inbox = if crate::ticket_runtime::is_managed_work_root(session) {
        config.work_peer_inbox.as_ref()
    } else {
        config.session_inbox.as_ref()
    };
    let (turn_refresh, observation) = if let Some(observed) = observed {
        (observed.refresh, observed.observation)
    } else if let Some((execution_id, continuing_run)) = observation_target {
        super::state_bridge::refresh_turn_boundary_with_observation(
            session,
            config.storage.as_ref(),
            config.persistence.as_ref(),
            turn_inbox,
            config.guidance_active_run_id.as_deref(),
            execution_id,
            if continuing_run {
                super::state_bridge::InboxAdmissionBoundary::ProviderTurn
            } else {
                super::state_bridge::InboxAdmissionBoundary::ProviderStartup
            },
        )
        .await
    } else {
        (
            super::state_bridge::refresh_turn_boundary_with_inbox_for_run(
                session,
                config.storage.as_ref(),
                config.persistence.as_ref(),
                turn_inbox,
                config.guidance_active_run_id.as_deref(),
            )
            .await,
            Default::default(),
        )
    };
    if turn_refresh.merged > 0 {
        tracing::debug!(
            session_id = %session.id,
            admitted_messages = turn_refresh.merged,
            "turn boundary admitted durable SessionInbox work"
        );
    }
    // A queued user message is already part of the durable transcript here,
    // and the current tool result is already complete. Publish the append now
    // so clients can render it before the next provider response begins.
    if let Some(event_tx) = event_tx {
        for message in turn_refresh
            .committed_messages
            .iter()
            .filter(|message| !bamboo_orchestration::managed_session::is_internal_handoff(message))
        {
            let _ = event_tx
                .send(AgentEvent::message_appended(&session.id, message))
                .await;
        }
    }
    if let Some(disk_mode) = turn_refresh.disk_permission_mode {
        runtime_state.set_permission_mode(disk_mode);
        session
            .agent_runtime_state
            .get_or_insert_with(AgentRuntimeState::default)
            .set_permission_mode(disk_mode);
    }

    // Publish only already-durable messages above, then stop before any prompt
    // preparation or provider/tool execution uses an input with unresolved ACK.
    if let Some(error) = turn_refresh.admission_error {
        return Err(AgentError::Tool(error));
    }

    // A host may tighten Root authority during the prior round's final tool.
    // Refresh its bounded durable proof before prompt/catalog construction so
    // the next provider request cannot advertise an already-revoked tool.
    if !authority_checked {
        super::state_bridge::refresh_round_root_tool_authority(session, config.storage.as_ref())
            .await?;
    }
    let controls = started.elapsed();

    ensure_not_cancelled(
        cancel_token,
        metrics_collector,
        &session.id,
        session.messages.len(),
    )?;

    let prompt_memory_exposure = refresh_round_prompt_context(
        session,
        config.prompt_memory_flags,
        config.project_context_resolver.as_deref(),
        config.app_data_dir.as_deref(),
        config.project_dream_store.as_ref(),
        config.storage.as_deref(),
    )
    .await?;

    tracing::debug!(target: "bamboo.session_persistence", phase="provider_turn_boundary",
        single_read=authority_checked, hosts_us=hosts.as_micros() as u64,
        controls_us=(controls-hosts).as_micros() as u64,
        context_us=(started.elapsed()-controls).as_micros() as u64,
        "Provider turn prepared");

    // Preserve the existing post-refresh observation point as well: a cancel
    // that arrives while context I/O is in flight must still stop before the
    // provider request. The check above is what prevents already-cancelled runs
    // from starting context work in the first place.
    ensure_not_cancelled(
        cancel_token,
        metrics_collector,
        &session.id,
        session.messages.len(),
    )?;
    Ok((
        prompt_memory_exposure,
        observation,
        turn_refresh.committed_messages,
    ))
}

/// Observe a publication already underway before the one bounded Inbox read.
/// Do not poll, wait on the parent resume lock, or make a second admission.
async fn observe_publishing_sibling(
    session: &Session,
    config: &AgentLoopConfig,
    cancel: &CancellationToken,
) {
    use crate::session_app::child_completion_coordinator::explicit_pair_wait;
    let (Some(wait), Some(router), Some(run), Some(inbox), Some(notifications)) = (
        explicit_pair_wait(session),
        config.session_update_router.as_ref(),
        config.guidance_active_run_id.as_deref(),
        config.session_inbox.as_ref(),
        config.session_activation_notifications.as_ref(),
    ) else {
        return;
    };
    // This optimization never queues for locks. One deadline covers the
    // entire observation, including the Inbox probe. Timeout drops only
    // local watch receivers and continues into ordinary admission.
    const BUDGET: std::time::Duration = std::time::Duration::from_millis(20);
    let deadline = tokio::time::Instant::now() + BUDGET;
    let Some(mut publishing) = router.pending_sibling_publication(session, run, wait) else {
        return;
    };
    let Some(mut wakes) = notifications.try_lock().map(|receiver| receiver.clone()) else {
        return;
    };
    let generation = *publishing.borrow();
    tokio::select! {
        biased;
        _ = cancel.cancelled() => (),
        _ = wakes.changed() => (),
        _ = tokio::time::sleep_until(deadline) => (),
        _ = async {
            // A mixed queue may carry a user turn or steering. Let it
            // proceed immediately, as well as any unknown queue state.
            if inbox.inspect(&session.id).await.is_ok_and(|backlog|
                backlog.pending == 1 && backlog.claimed == 0
                    && backlog.oldest_generation == Some(generation)
                    && backlog.interrupt_pending())
            {
                #[cfg(test)]
                let _ = crate::session_app::child_completion_coordinator::OBSERVING_CHILD_PUBLICATION
                    .try_with(|observer| observer.notify_one());
                let _ = publishing.changed().await;
            }
        } => (),
    }
}

// ---- round_state functions ----

pub(super) fn update_task_round_state(
    task_context: &mut Option<TaskLoopContext>,
    round: usize,
    max_rounds: Option<usize>,
) {
    if let Some(ctx) = task_context.as_mut() {
        ctx.current_round = round as u32;
        ctx.max_rounds = max_rounds.map(|value| value as u32);
    }
}

pub(crate) fn new_execution_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

pub(crate) fn build_round_id(session_id: &str, execution_id: &str, round: usize) -> String {
    debug_assert!(
        !execution_id.is_empty(),
        "round metrics require an execution identity"
    );
    format!("{session_id}-run-{execution_id}-round-{}", round + 1)
}

pub(super) fn build_auxiliary_round_id(
    session_id: &str,
    execution_id: &str,
    purpose: &str,
    round_number: usize,
) -> String {
    debug_assert!(
        !execution_id.is_empty(),
        "auxiliary round metrics require an execution identity"
    );
    format!("{session_id}-run-{execution_id}-{purpose}-round-{round_number}")
}

pub(super) fn log_round_start(
    debug_enabled: bool,
    session_id: &str,
    round: usize,
    max_rounds: Option<usize>,
    message_count: usize,
) {
    if debug_enabled {
        tracing::debug!(
            "[{}] round_start: {}",
            session_id,
            serde_json::json!({
                "round": round + 1,
                "round_cap": max_rounds,
                "message_count": message_count,
            })
        );
    }
}

// ---- cancellation ----

fn ensure_not_cancelled(
    cancel_token: &CancellationToken,
    metrics_collector: Option<&MetricsCollector>,
    session_id: &str,
    message_count: usize,
) -> Result<(), AgentError> {
    if cancel_token.is_cancelled() {
        super::metrics_lifecycle::record_session_cancelled(
            metrics_collector,
            session_id,
            message_count as u32,
        );
        return Err(AgentError::Cancelled);
    }
    Ok(())
}

// ---- prompt metadata ----

fn persist_round_prompt_metadata(session: &mut Session, prompt: &str) {
    // Task list and external memory are sourced from session state/field (not
    // reparsed from system-message markers), since they ride volatile blocks now.
    let task_list_text = session.format_task_list_for_prompt();
    let external_memory = super::prompt_context::render_external_memory_section(session);
    let sections = build_round_prompt_sections(
        prompt,
        &task_list_text,
        external_memory.as_deref().unwrap_or_default(),
    );
    let report = PromptAssemblyReport::from_sections(sections, prompt);
    session.metadata.insert(
        RUNTIME_PROMPT_FLAGS_KEY.to_string(),
        report.component_flags_value(),
    );
    session.metadata.insert(
        RUNTIME_PROMPT_LENGTHS_KEY.to_string(),
        report.component_lengths_value(),
    );
    session.metadata.insert(
        RUNTIME_PROMPT_SECTION_LAYOUT_KEY.to_string(),
        report.section_layout_value(),
    );

    let task_list = (!task_list_text.trim().is_empty()).then(|| task_list_text.clone());

    let mut snapshot = super::session_setup::prompt_setup::read_prompt_snapshot_metadata(session)
        .unwrap_or_else(|| PromptSnapshot {
            base_system_prompt: session
                .metadata
                .get("base_system_prompt")
                .cloned()
                .unwrap_or_default(),
            enhancement_prompt: session.enhance_prompt(),
            project_context: session
                .metadata
                .get(crate::project_context::PROJECT_CONTEXT_RENDERED_KEY)
                .cloned(),
            workspace_context: super::session_setup::prompt_setup::workspace_context_from_session(
                session,
            ),
            instruction_context: session.workspace_path_meta().and_then(|workspace_path| {
                crate::runtime::context::instruction::build_instruction_prompt_context(
                    &workspace_path,
                )
            }),
            env_context: crate::runtime::context::build_env_prompt_context(),
            skill_context: session.metadata.get("skill.context").cloned(),
            tool_guide_context: None,
            dream_notebook: None,
            session_memory_note: None,
            project_memory_index: None,
            relevant_durable_memories: None,
            project_dream: None,
            global_dream_fallback: None,
            prompt_memory_observability: None,
            external_memory: None,
            task_list: None,
            effective_system_prompt: prompt.trim().to_string(),
        });
    let external_memory_parts =
        bamboo_agent_core::parse_prompt_external_memory_sections(external_memory.as_deref());
    snapshot.dream_notebook = external_memory_parts.dream_notebook;
    snapshot.session_memory_note = external_memory_parts.session_memory_note;
    snapshot.project_memory_index = external_memory_parts.project_memory_index;
    snapshot.relevant_durable_memories = external_memory_parts.relevant_durable_memories;
    snapshot.project_dream = external_memory_parts.project_dream;
    snapshot.global_dream_fallback = external_memory_parts.global_dream_fallback;
    snapshot.prompt_memory_observability = session
        .metadata
        .get(PROMPT_MEMORY_OBSERVABILITY_KEY)
        .and_then(|raw| {
            serde_json::from_str::<bamboo_agent_core::PromptMemoryObservability>(raw).ok()
        });
    snapshot.external_memory = external_memory;
    snapshot.task_list = task_list;
    snapshot.effective_system_prompt = prompt.trim().to_string();
    persist_prompt_snapshot_metadata(session, snapshot);
}

fn build_round_prompt_sections(
    prompt: &str,
    task_list: &str,
    external_memory: &str,
) -> Vec<super::session_setup::prompt_setup::PromptSection> {
    use super::session_setup::prompt_setup::{PromptLayer, PromptSection};

    vec![
        PromptSection::new("round_base_prompt", PromptLayer::CoreStatic, false, prompt),
        PromptSection::new(
            "external_memory",
            PromptLayer::EnvironmentWorkspace,
            true,
            external_memory,
        ),
        PromptSection::new(
            "task_list",
            PromptLayer::EnvironmentWorkspace,
            true,
            task_list,
        ),
    ]
}

fn log_round_prompt_refresh_summary(session_id: &str, prompt: &str) {
    tracing::info!(
        "[{}] Round prompt refresh summary: effective_len={} chars",
        session_id,
        prompt.len(),
    );
}

// ---- Main prepare_round function (for lifecycle adapter) ----

pub(crate) async fn prepare_round(
    session: &mut Session,
    task_context: &mut Option<TaskLoopContext>,
    runtime_state: &mut AgentRuntimeState,
    config: &AgentLoopConfig,
    _tools: &dyn ToolExecutor,
    frame: &RoundPreludeFrame<'_>,
) -> Result<String, AgentError> {
    prepare_round_inner(
        session,
        task_context,
        runtime_state,
        config,
        _tools,
        frame,
        false,
    )
    .await
    .map(|prepared| prepared.round_id)
}

pub(crate) async fn prepare_round_with_observation(
    session: &mut Session,
    task_context: &mut Option<TaskLoopContext>,
    runtime_state: &mut AgentRuntimeState,
    config: &AgentLoopConfig,
    _tools: &dyn ToolExecutor,
    frame: &RoundPreludeFrame<'_>,
) -> Result<crate::runtime::managers::lifecycle::ObservedRoundPreparation, AgentError> {
    prepare_round_inner(
        session,
        task_context,
        runtime_state,
        config,
        _tools,
        frame,
        true,
    )
    .await
}

async fn prepare_round_inner(
    session: &mut Session,
    task_context: &mut Option<TaskLoopContext>,
    runtime_state: &mut AgentRuntimeState,
    config: &AgentLoopConfig,
    _tools: &dyn ToolExecutor,
    frame: &RoundPreludeFrame<'_>,
    capture: bool,
) -> Result<crate::runtime::managers::lifecycle::ObservedRoundPreparation, AgentError> {
    // Bind frame fields as locals so the rest of the function body stays unchanged.
    let round = frame.round;
    let max_rounds = frame.max_rounds;
    let cancel_token = frame.cancel_token;
    let metrics_collector = frame.metrics_collector;
    let session_id = frame.session_id;
    let model_name = frame.model_name;
    let debug_enabled = frame.debug_enabled;

    let (_, observation, _) = refresh_round_boundary_inner(
        session,
        runtime_state,
        config,
        None,
        cancel_token,
        metrics_collector,
        capture.then_some((
            frame.execution_id,
            round > 0 || config.initial_untrusted_inputs().is_some(),
        )),
    )
    .await?;
    update_task_round_state(task_context, round, max_rounds);

    let round_id = build_round_id(session_id, frame.execution_id, round);
    log_round_start(
        debug_enabled,
        session_id,
        round,
        max_rounds,
        session.messages.len(),
    );

    super::metrics_lifecycle::record_round_started(
        metrics_collector,
        &round_id,
        session_id,
        model_name,
    );

    Ok(
        crate::runtime::managers::lifecycle::ObservedRoundPreparation {
            round_id,
            observation,
        },
    )
}

#[cfg(test)]
#[path = "round_prelude/model_routing_tests.rs"]
mod model_routing_tests;

#[cfg(test)]
mod project_prompt_tests {
    use async_trait::async_trait;
    use bamboo_agent_core::{Message, Session};
    use bamboo_domain::{ProjectId, ProjectResourceSummary, WorkspaceBinding};
    use bamboo_memory::memory_store::MemoryStore;

    use crate::project_context::{
        ProjectContextError, ProjectContextResolver, ProjectContextSource, ProjectDescriptor,
    };

    struct StaticSource(ProjectDescriptor);

    #[async_trait]
    impl ProjectContextSource for StaticSource {
        async fn find_project(
            &self,
            project_id: &ProjectId,
        ) -> Result<Option<ProjectDescriptor>, ProjectContextError> {
            Ok((&self.0.id == project_id).then(|| self.0.clone()))
        }
    }

    struct OwnedWorkspaceSource {
        descriptor: ProjectDescriptor,
        owner: ProjectId,
    }

    #[async_trait]
    impl ProjectContextSource for OwnedWorkspaceSource {
        async fn find_project(
            &self,
            project_id: &ProjectId,
        ) -> Result<Option<ProjectDescriptor>, ProjectContextError> {
            Ok((&self.descriptor.id == project_id).then(|| self.descriptor.clone()))
        }

        async fn find_workspace_owner(
            &self,
            _workspace: &std::path::Path,
        ) -> Result<Option<ProjectId>, ProjectContextError> {
            Ok(Some(self.owner.clone()))
        }
    }

    #[tokio::test]
    async fn per_round_resolution_preserves_system_and_refreshes_workspace_metadata() {
        let directory = tempfile::tempdir().expect("tempdir");
        let first = directory.path().join("main");
        let second = directory.path().join("worktree");
        std::fs::create_dir_all(&first).expect("first");
        std::fs::create_dir_all(&second).expect("second");
        let first = first.canonicalize().expect("canonical first workspace");
        let second = second.canonicalize().expect("canonical second workspace");
        let project_id = ProjectId::parse("project-1").expect("project id");
        let descriptor = ProjectDescriptor {
            id: project_id.clone(),
            name: "Zenith".to_string(),
            project_path: Some(first.clone()),
            home: directory.path().join("projects/project-1"),
            workspace_bindings: vec![
                WorkspaceBinding {
                    path: first.to_string_lossy().to_string(),
                    label: None,
                    git_common_dir: None,
                },
                WorkspaceBinding {
                    path: second.to_string_lossy().to_string(),
                    label: None,
                    git_common_dir: None,
                },
            ],
            resources: ProjectResourceSummary {
                project_id: project_id.clone(),
                resource_revision: 1,
                resources: Vec::new(),
            },
        };
        let resolver = ProjectContextResolver::new(std::sync::Arc::new(StaticSource(descriptor)));
        let mut session = Session::new("session-1", "model");
        session.set_project_id_meta(project_id.to_string());
        session.set_workspace_path_meta(first.to_string_lossy().to_string());
        session.add_message(Message::system("Base"));
        let system_id = session.messages[0].id.clone();

        let memory = MemoryStore::new(directory.path().join("jiandu"));
        memory
            .write_session_topic("session-1", "default", "memory refresh marker")
            .await
            .expect("write session memory note");

        super::refresh_project_context(&mut session, Some(&resolver))
            .await
            .expect("first Project refresh");
        assert_eq!(session.messages[0].id, system_id);
        assert_eq!(session.messages[0].content, "Base");
        let project_context = session
            .metadata
            .get(crate::project_context::PROJECT_CONTEXT_RENDERED_KEY)
            .expect("path-free Project model context")
            .clone();
        assert!(project_context.contains("Project ID: project-1"));
        assert!(!project_context.contains(directory.path().to_string_lossy().as_ref()));

        session.set_workspace_path_meta(second.to_string_lossy().to_string());
        super::refresh_round_prompt_context(
            &mut session,
            crate::runtime::config::PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            Some(&resolver),
            Some(directory.path()),
            None,
            None,
        )
        .await
        .expect("second full prompt refresh");
        let second_workspace = bamboo_config::paths::path_to_display_string(
            &second.canonicalize().expect("canonical second workspace"),
        );
        assert_eq!(session.messages[0].id, system_id);
        assert_eq!(session.messages[0].content.as_bytes(), b"Base");
        assert_eq!(
            session
                .metadata
                .get(crate::project_context::PROJECT_CONTEXT_RENDERED_KEY),
            Some(&project_context)
        );
        assert_eq!(
            session.workspace_path_meta().as_deref(),
            Some(second_workspace.as_str())
        );
        assert!(session
            .prompt_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.workspace_context.as_deref())
            .is_some_and(|context| context.contains(&second_workspace)));
        let snapshot = session
            .prompt_snapshot
            .as_ref()
            .expect("full prompt snapshot after round refresh");
        assert_eq!(
            snapshot.project_context.as_deref(),
            Some(project_context.as_str())
        );
        assert!(snapshot.session_memory_note.is_none());
        assert!(snapshot.external_memory.is_none());
        assert_eq!(snapshot.effective_system_prompt.as_bytes(), b"Base");
        assert!(session.messages.iter().all(|message| {
            !message
                .content
                .contains(crate::runtime::context::PROJECT_CONTEXT_START_MARKER)
                && !message
                    .content
                    .contains(crate::runtime::context::WORKSPACE_CONTEXT_START_MARKER)
                && !message.content.contains(&second_workspace)
                && !message.content.contains("memory refresh marker")
                && !message.content.contains("External memory")
        }));
        assert_eq!(
            session
                .metadata
                .get(crate::project_context::WORKSPACE_BINDING_STATUS_METADATA_KEY)
                .map(String::as_str),
            Some(crate::project_context::WorkspaceBindingStatus::Registered.as_str())
        );
    }

    #[tokio::test]
    async fn round_project_refresh_fails_closed_for_invalid_missing_and_cross_project_context() {
        let directory = tempfile::tempdir().expect("tempdir");
        let workspace = directory.path().join("workspace");
        std::fs::create_dir_all(&workspace).expect("workspace");
        let project_id = ProjectId::parse("round-project").expect("project id");
        let descriptor = ProjectDescriptor {
            id: project_id.clone(),
            name: "Round Project".to_string(),
            project_path: Some(workspace.clone()),
            home: directory.path().join("projects/round-project"),
            workspace_bindings: Vec::new(),
            resources: ProjectResourceSummary {
                project_id: project_id.clone(),
                resource_revision: 1,
                resources: Vec::new(),
            },
        };
        let resolver =
            ProjectContextResolver::new(std::sync::Arc::new(StaticSource(descriptor.clone())));

        let mut invalid = Session::new("round-invalid-project", "model");
        invalid
            .metadata
            .insert("project_id".to_string(), "../invalid".to_string());
        let error = super::refresh_project_context(&mut invalid, Some(&resolver))
            .await
            .expect_err("invalid identity must stop the round");
        assert!(matches!(
            error,
            bamboo_agent_core::AgentError::ProjectContext(ref message)
                if message.contains("invalid Project identity")
        ));

        let mut missing = Session::new("round-missing-project", "model");
        missing.set_project_id_meta("missing-project");
        let error = super::refresh_project_context(&mut missing, Some(&resolver))
            .await
            .expect_err("missing assigned Project must stop the round");
        assert!(matches!(
            error,
            bamboo_agent_core::AgentError::ProjectContext(ref message)
                if message.contains("unavailable")
        ));

        let foreign_owner = ProjectId::parse("foreign-owner").expect("foreign Project id");
        let owned_resolver =
            ProjectContextResolver::new(std::sync::Arc::new(OwnedWorkspaceSource {
                descriptor,
                owner: foreign_owner,
            }));
        let mut cross_project = Session::new("round-cross-project", "model");
        cross_project.set_project_id_meta(project_id);
        cross_project.set_workspace_path_meta(workspace.to_string_lossy().into_owned());
        let error = super::refresh_project_context(&mut cross_project, Some(&owned_resolver))
            .await
            .expect_err("cross-Project workspace must stop the round");
        assert!(matches!(
            error,
            bamboo_agent_core::AgentError::ProjectContext(ref message)
                if message.contains("belongs to Project")
        ));
    }

    #[tokio::test]
    async fn round_project_refresh_keeps_unassigned_unbound_legacy_session_executable() {
        let directory = tempfile::tempdir().expect("tempdir");
        let project_id = ProjectId::parse("unrelated-project").expect("project id");
        let descriptor = ProjectDescriptor {
            id: project_id.clone(),
            name: "Unrelated".to_string(),
            project_path: None,
            home: directory.path().join("projects/unrelated-project"),
            workspace_bindings: Vec::new(),
            resources: ProjectResourceSummary {
                project_id,
                resource_revision: 1,
                resources: Vec::new(),
            },
        };
        let resolver = ProjectContextResolver::new(std::sync::Arc::new(StaticSource(descriptor)));
        let mut session = Session::new("round-unassigned-legacy", "model");
        session.add_message(Message::system("legacy base prompt"));

        super::refresh_project_context(&mut session, Some(&resolver))
            .await
            .expect("unassigned unbound legacy session remains executable");
        assert_eq!(session.messages[0].content, "legacy base prompt");
    }
}
