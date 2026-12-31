//! Session finalization helpers for the agent loop runner.

use tokio::sync::mpsc;

use crate::runtime::config::AgentLoopConfig;
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::{AgentEvent, Session};
use bamboo_domain::AgentStatusState;
use bamboo_metrics::MetricsCollector;

#[allow(clippy::too_many_arguments)]
pub(crate) async fn finalize_session(
    task_context: Option<TaskLoopContext>,
    completed_version_at_start: Option<u64>,
    session: &mut Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    session_id: &str,
    config: &AgentLoopConfig,
    metrics_collector: Option<&MetricsCollector>,
    sent_complete: bool,
    runtime_state: &mut bamboo_domain::AgentRuntimeState,
) {
    super::task_lifecycle::finalize_task_context(
        task_context,
        completed_version_at_start,
        session,
        event_tx,
        session_id,
        config,
    )
    .await;

    if !sent_complete {
        let _ = event_tx
            .send(AgentEvent::Complete {
                usage: Default::default(),
            })
            .await;
    }
    let suspended = matches!(runtime_state.status, AgentStatusState::Suspended);
    super::metrics_lifecycle::record_session_completed_if_resolved(
        metrics_collector,
        session_id,
        session.messages.len() as u32,
        session.has_pending_question() || suspended,
    );

    if !suspended {
        release_workflow(session, session_id, config, "completed").await;
        runtime_state.status = AgentStatusState::Completed;
    }
    super::state_bridge::write_runtime_state(session, runtime_state);
}

pub(super) async fn release_workflow(
    session: &Session,
    session_id: &str,
    config: &AgentLoopConfig,
    reason: &str,
) {
    let Some(skill_manager) = config.skill_manager.as_ref() else {
        return;
    };
    let workspace = session.workspace_path_meta().map(std::path::PathBuf::from);
    if let Err(error) = skill_manager
        .release_activation_for_workspace(session_id, workspace.as_deref())
        .await
    {
        tracing::warn!(
            "[{session_id}] Failed to release {reason} workflow activation snapshot: {error}"
        );
    }
}

#[cfg(test)]
mod tests;
