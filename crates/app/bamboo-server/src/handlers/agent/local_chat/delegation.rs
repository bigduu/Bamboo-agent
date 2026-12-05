//! The JSONL turn owns the result. The native Child owns execution and its
//! durable launch generation. Its Task ID is the Child session ID.

use std::collections::HashMap;
use std::time::Duration;

use bamboo_agent_core::tools::{FrameworkSessionToolKind, FunctionSchema, ToolCall, ToolSchema};
use bamboo_agent_core::AgentEvent;
use bamboo_domain::{ProviderModelRef, Session, SessionKind};
use bamboo_engine::execution::child_completion::{
    is_local_chat_delegation_parent, ChildCompletionSource, LOCAL_CHAT_DELEGATION_ROLE,
};
use bamboo_engine::external_agents::config::LOCAL_ACTOR_AGENT_ID;
use bamboo_engine::project_context::WorkspaceSource;
use bamboo_engine::session_app::child_session::{
    cancel_child_action, create_child_action, CreateChildInput,
};
use bamboo_storage::local_chat::{
    Delegation, DelegationResult, DelegationStatus, DELEGATION_LINEAGE_ORIGIN,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::CancellationToken;

use super::{blocking, AppState};

const TOOL: &str = "SubAgent";
pub(super) const DISABLED: &str = "SubAgent is disabled for this chat.";
const MAX_ASSIGNMENT_BYTES: usize = 8 * 1024;
const MAX_RESULT_BYTES: usize = 64 * 1024;
const RECHECK: Duration = Duration::from_secs(5);

pub(super) fn enabled(config: &bamboo_llm::Config) -> bool {
    !config
        .disabled_tool_references()
        .into_iter()
        .any(|reference| {
            bamboo_domain::resolve_disabled_tool_reference_name(&reference, |name| name == TOOL)
                .is_some_and(|name| name == TOOL)
        })
}

pub(super) fn tool() -> ToolSchema {
    ToolSchema {
        schema_type: "function".into(),
        function: FunctionSchema {
            name: TOOL.into(),
            description: "Delegate one self-contained text analysis when the user asks for a subagent. Include the necessary context. The local child cannot use tools or access a project. Use its returned result to answer the user.".into(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {"message": {"type":"string","description":"The bounded text assignment and any context required to answer it"}},
                "required": ["message"],
                "additionalProperties": false
            }),
        },
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    message: String,
}

pub(super) fn assignment(call: &ToolCall) -> Result<String, String> {
    if call.function.name != TOOL || call.tool_type != "function" {
        return Err("Local chat can only delegate a text task with SubAgent".into());
    }
    let request: Assignment = serde_json::from_str(&call.function.arguments)
        .map_err(|_| "SubAgent requires a text message".to_string())?;
    let message = request.message.trim();
    if message.is_empty() || message.len() > MAX_ASSIGNMENT_BYTES {
        return Err("The delegated message is empty or exceeds its size limit".into());
    }
    Ok(message.to_owned())
}

pub(super) fn unavailable(content: impl Into<String>) -> DelegationResult {
    DelegationResult {
        status: DelegationStatus::Unavailable,
        content: content.into(),
    }
}

pub(super) async fn resolve(
    state: &actix_web::web::Data<AppState>,
    id: &str,
    birth: DateTime<Utc>,
    target: &ProviderModelRef,
    task: &Delegation,
    new_assignment: Option<String>,
    cancel: &CancellationToken,
) -> DelegationResult {
    let task_id = task.task_id.to_string();
    match observe(state, id, birth, target, &task_id, new_assignment, cancel).await {
        Ok(result) => result,
        Err(error) => {
            tracing::warn!(session_id = id, %task_id, %error, "Local Chat delegation failed");
            unavailable("The local Actor could not confirm a result for this task.")
        }
    }
}

async fn observe(
    state: &actix_web::web::Data<AppState>,
    id: &str,
    birth: DateTime<Utc>,
    target: &ProviderModelRef,
    task_id: &str,
    new_assignment: Option<String>,
    cancel: &CancellationToken,
) -> anyhow::Result<DelegationResult> {
    if new_assignment.is_some() && !enabled(&*state.config.read().await) {
        return Ok(unavailable(DISABLED));
    }
    // Subscribe before dispatch/lookup so a fast terminal commit cannot be missed.
    let mut events = state.account_sink.subscribe();
    let parent = match state.storage.load_runtime_control_plane(id).await? {
        Some(parent) => parent,
        None if new_assignment.is_some() => create_parent(state, id, birth, target).await?,
        None => return Ok(unavailable("The Actor did not leave a recoverable task.")),
    };
    anyhow::ensure!(
        is_local_chat_delegation_parent(&parent) && parent.created_at == birth,
        "Child lineage parent does not match the JSONL chat"
    );
    let recovering = new_assignment.is_none();
    if let Some(assignment) = new_assignment {
        // The caller has waited for the intent's fsync. Only this original
        // admission can create the Child. A cold reattach only observes it.
        let host = state.clone();
        let child_id = task_id.to_owned();
        let target = target.clone();
        let launch_parent = parent.clone();
        let cancel = cancel.clone();
        // Own the whole native admission across parent cancellation. If Stop
        // raced with child publication, this task can still cancel the Child.
        let dispatch = tokio::spawn(async move {
            if cancel.is_cancelled() {
                return Ok(());
            }
            let result = dispatch(&host, &launch_parent, &target, &child_id, assignment).await;
            if cancel.is_cancelled() && !host.local_chats.shutting_down() {
                cancel_child(&host, &launch_parent.id, &child_id).await;
            }
            result
        })
        .await?;
        if let Err(error) = dispatch {
            // Saving the Child and enqueueing it are separate operations.
            // If it was saved, leave its generation under Actor ownership.
            if state
                .storage
                .load_runtime_control_plane(task_id)
                .await?
                .is_none()
            {
                return Err(error);
            }
            tracing::warn!(%task_id, %error, "Actor Child exists after a dispatch error");
        }
    }

    let mut owner_missing_since = None;
    loop {
        let Some(child) = state.storage.load_runtime_control_plane(task_id).await? else {
            return Ok(unavailable("The Actor did not leave a recoverable task."));
        };
        verify_child(&parent, &child)?;
        let status = child.last_run_status();
        match status.as_deref() {
            Some("completed") => {
                let child = state
                    .storage
                    .load_session(task_id)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("Completed Child is missing"))?;
                verify_child(&parent, &child)?;
                if let Some(result) = ChildCompletionSource::read_committed_result(&child, &parent)
                {
                    let mut content =
                        result[..result.floor_char_boundary(MAX_RESULT_BYTES)].to_owned();
                    if result.len() > MAX_RESULT_BYTES {
                        content.push_str("\n[Child response truncated]");
                    }
                    return Ok(DelegationResult {
                        status: DelegationStatus::Completed,
                        content,
                    });
                }
            }
            Some("cancelled") => {
                return Ok(DelegationResult {
                    status: DelegationStatus::Cancelled,
                    content: "The local Actor cancelled the task.".into(),
                })
            }
            Some("error" | "timeout" | "skipped") => {
                return Ok(DelegationResult {
                    status: DelegationStatus::Error,
                    content: "The local Actor ended the task without a result.".into(),
                })
            }
            _ => {}
        }
        if recovering
            && matches!(
                status.as_deref(),
                Some("pending" | "running" | "suspended" | "completed")
            )
            && !state
                .session_activation_router
                .has_activation_owner_or_reservation(task_id)
                .await
        {
            // Recheck once after the previous owner's terminal handoff window.
            // A started generation with no result stays interrupted on recovery.
            if owner_missing_since
                .get_or_insert_with(tokio::time::Instant::now)
                .elapsed()
                >= RECHECK
            {
                return Ok(unavailable(
                    "Bamboo restarted before the Actor result was committed.",
                ));
            }
        } else {
            owner_missing_since = None;
        }
        // Events wake the normal path. A quiet fallback covers lagged delivery
        // and Actor repair that took place without a subscriber.
        let next = async {
            loop {
                match events.recv().await {
                    Ok(event)
                        if event.session_id.as_deref() == Some(task_id)
                            && matches!(
                                event.event,
                                AgentEvent::SessionHistoryCommitted { .. }
                                    | AgentEvent::SessionDeleted { .. }
                            ) =>
                    {
                        break
                    }
                    Ok(event)
                        if matches!(
                            &event.event,
                            AgentEvent::SubAgentCompleted { child_session_id, .. } if child_session_id == task_id
                        ) =>
                    {
                        break
                    }
                    Ok(_) => {}
                    Err(RecvError::Lagged(_)) => break,
                    Err(RecvError::Closed) => {
                        tokio::time::sleep(RECHECK).await;
                        break;
                    }
                }
            }
        };
        let _ = tokio::time::timeout(RECHECK, next).await;
    }
}

pub(super) async fn cancel_child(state: &AppState, id: &str, task_id: &str) {
    let result = async {
        let Some(parent) = state.storage.load_runtime_control_plane(id).await? else {
            return Ok(());
        };
        if !is_local_chat_delegation_parent(&parent) {
            return Ok(());
        }
        let Some(child) = state.storage.load_runtime_control_plane(task_id).await? else {
            return Ok(());
        };
        if verify_child(&parent, &child).is_ok() {
            cancel_child_action(state.child_adapter.as_ref(), id, task_id.to_owned()).await?;
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;
    if let Err(error) = result {
        tracing::warn!(session_id = id, %task_id, %error, "Could not cancel the Local Chat Child");
    }
}

fn verify_child(parent: &Session, child: &Session) -> anyhow::Result<()> {
    anyhow::ensure!(
        child.kind == SessionKind::Child
            && child.parent_session_id.as_deref() == Some(parent.id.as_str())
            && child.parent_created_at == Some(parent.created_at)
            && child.root_session_id == parent.id
            && child.child_launch_generation() == 1
            && child.subagent_type().as_deref() == Some(LOCAL_CHAT_DELEGATION_ROLE),
        "Actor Child does not match the JSONL task's lineage and launch generation"
    );
    Ok(())
}

async fn create_parent(
    state: &AppState,
    id: &str,
    birth: DateTime<Utc>,
    target: &ProviderModelRef,
) -> anyhow::Result<Session> {
    let _guard = state.persistence.acquire_lock(id).await;
    if let Some(parent) = state.storage.load_runtime_control_plane(id).await? {
        return Ok(parent);
    }
    let mut parent = Session::new(id, &target.model);
    parent.created_at = birth;
    parent.updated_at = birth;
    parent.model_ref = Some(target.clone());
    parent.set_provider_name(&target.provider);
    parent
        .metadata
        .insert("session.origin.v1".into(), DELEGATION_LINEAGE_ORIGIN.into());
    state.storage.save_session(&parent).await?;
    Ok(parent)
}

async fn dispatch(
    state: &AppState,
    parent: &Session,
    target: &ProviderModelRef,
    task_id: &str,
    assignment: String,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        state
            .storage
            .load_runtime_control_plane(task_id)
            .await?
            .is_none(),
        "The delegated Task ID is already in use"
    );
    let runtime_metadata =
        HashMap::from([("external.agent_id".into(), LOCAL_ACTOR_AGENT_ID.into())]);
    let mut probe = Session::new_child_of(task_id, parent, &target.model, "Chat delegation");
    probe.metadata.clone_from(&runtime_metadata);
    // The role determines placement. Local Chat only admits the in-process
    // native route and does not inherit a configured remote worker.
    probe.set_subagent_type(LOCAL_CHAT_DELEGATION_ROLE);
    anyhow::ensure!(
        state.spawn_scheduler.supports_native_child_startup(&probe),
        "The native local Actor route is unavailable"
    );
    let workspace = state
        .app_data_dir
        .join("local-chats")
        .join("delegation-workspace");
    let workspace = blocking(move || {
        std::fs::create_dir_all(&workspace)?;
        workspace.canonicalize()
    })
    .await?;
    let disabled_tools = FrameworkSessionToolKind::ALL
        .into_iter()
        .map(|kind| kind.execution_name())
        .chain(["Read", "Glob", "Grep", "GetFileInfo", "ViewImage", TOOL])
        .map(str::to_owned)
        .collect();
    anyhow::ensure!(enabled(&*state.config.read().await), "{DISABLED}");
    create_child_action(
        state.child_adapter.as_ref(),
        CreateChildInput {
            parent_session: parent.clone(),
            child_id: task_id.into(),
            title: "Chat delegation".into(),
            responsibility: "Return the requested text analysis to Local Chat.".into(),
            assignment_prompt: assignment,
            subagent_type: LOCAL_CHAT_DELEGATION_ROLE.into(),
            workspace: workspace.to_string_lossy().into_owned(),
            workspace_source: WorkspaceSource::Explicit,
            model_override: None,
            model_ref_override: Some(target.clone()),
            runtime_metadata,
            read_only: true,
            auto_run: true,
            reasoning_effort: None,
            lifecycle: None,
            resident_name: None,
            resident_context: None,
            disabled_tools: Some(disabled_tools),
            context_fork: None,
        },
    )
    .await?;
    Ok(())
}
