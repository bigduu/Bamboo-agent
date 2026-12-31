use chrono::Utc;
use tokio::sync::mpsc;

use crate::runtime::config::AgentLoopConfig;
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::{AgentEvent, Session};
use bamboo_domain::SessionCallerReference;

pub(in crate::runtime::runner) async fn finalize_task_context(
    task_context: Option<TaskLoopContext>,
    completed_version_at_start: Option<u64>,
    session: &mut Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    session_id: &str,
    config: &AgentLoopConfig,
) {
    let Some(ctx) = task_context else {
        return;
    };

    if SessionCallerReference::from(&*session).is_ordinary_root() {
        if let Some(version) = commit_ordinary_task_context(
            &ctx,
            completed_version_at_start,
            session,
            event_tx,
            config,
        )
        .await
        {
            send_task_completed(&ctx, event_tx, session_id, version).await;
        }
        return;
    }

    if completed_version_at_start != Some(ctx.version) {
        send_task_completed(&ctx, event_tx, session_id, ctx.version).await;
    }

    let version = ctx.version;
    let task_list_title = session
        .task_list
        .as_ref()
        .map(|task_list| task_list.title.clone())
        .unwrap_or_else(|| "Agent Tasks".to_string());
    session.set_task_list_version_meta(version.to_string());
    let mut task_list = ctx.into_task_list_with_title(task_list_title);
    task_list.session_id.clone_from(&session.id);
    session.task_list = Some(task_list);
    session.updated_at = Utc::now();

    tracing::debug!(
        "[{}] Synced TaskLoopContext to session, version={}",
        session_id,
        version
    );

    if let Some(ref persistence) = config.persistence {
        if let Err(error) = persistence.save_runtime_session(session).await {
            tracing::warn!(
                "[{}] Failed to save session after agent loop: {}",
                session_id,
                error
            );
        } else {
            tracing::debug!("[{}] Session saved with updated task list", session_id);
        }
    }
}

async fn commit_ordinary_task_context(
    context: &TaskLoopContext,
    completed_version_at_start: Option<u64>,
    session: &mut Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    config: &AgentLoopConfig,
) -> Option<u64> {
    let persistence = config.persistence.as_ref();
    session.updated_at = Utc::now();
    if let Some(persistence) = persistence {
        // Save the run and reconcile its base before attempting to commit the
        // inferred Task state. The checkpoint publishes only durable state.
        if let Err(error) = persistence.checkpoint_runtime_session(session).await {
            tracing::warn!(session_id = %session.id, %error, "Task finalization checkpoint failed");
            return None;
        }
    }
    if !context.matches_task_plan(session) {
        return None;
    }

    let task_version = session.task_list_version_meta();
    let has_task_version = task_version.is_some();
    let base_version = task_version
        .or_else(|| session.todo_list_version_meta())
        .and_then(|version| version.parse::<u64>().ok())
        .unwrap_or(0);
    let advanced = context.version > base_version;
    // Task readback exposes only the canonical version, even when the tracker
    // initialized from an older Todo list version.
    let needs_version_migration = !has_task_version && base_version > 0;
    if !advanced && !needs_version_migration {
        session.set_task_list_version_meta(base_version.to_string());
        // Writes committed during this run already match the durable version.
        // Only a completion inherited unchanged from startup is a replay.
        return (completed_version_at_start != Some(base_version)).then_some(base_version);
    }

    let task_list = context.to_task_list_with_title(&session.task_list.as_ref()?.title);
    // Both the snapshot and completion event must supersede every live delta.
    let minimum_version = if advanced {
        context.version.saturating_add(1)
    } else {
        base_version
    };
    let version = if let Some(persistence) = persistence {
        match persistence
            .commit_inferred_task_progress(session, &task_list, minimum_version)
            .await
        {
            Ok(committed) => committed?,
            Err(error) => {
                tracing::warn!(session_id = %session.id, %error, "Inferred Task state could not commit");
                return None;
            }
        }
    } else {
        minimum_version
    };

    session.set_task_list_version_meta(version.to_string());
    session.set_task_list(task_list.clone());
    let _ = event_tx
        .send(AgentEvent::TaskListUpdated {
            task_list,
            version: Some(version),
        })
        .await;
    Some(version)
}

async fn send_task_completed(
    context: &TaskLoopContext,
    event_tx: &mpsc::Sender<AgentEvent>,
    session_id: &str,
    version: u64,
) {
    if context.is_all_completed() {
        tracing::info!("[{}] All task items completed", session_id);
        let _ = event_tx
            .send(AgentEvent::TaskListCompleted {
                session_id: session_id.to_string(),
                completed_at: Utc::now(),
                total_rounds: context.current_round + 1, // Convert 0-indexed to 1-indexed for display.
                total_tool_calls: context.items.iter().map(|item| item.tool_calls.len()).sum(),
                version: Some(version),
            })
            .await;
    }
}
