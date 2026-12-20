use std::{future::Future, io};

use bamboo_domain::{
    ChildActorRuntimeWrite, Session, SessionAuthorityConflict, SessionAuthorityIdentity,
    SessionKind,
};

/// Carry the observed base through the existing runtime writer selection.
/// This precondition conveys no write authority. Each selected writer still
/// applies its normal Session, Actor and storage guards.
struct TaskUpdateBase {
    id: String,
    kind: SessionKind,
    created_at: chrono::DateTime<chrono::Utc>,
    parent_id: Option<String>,
    root_id: String,
    authority: SessionAuthorityIdentity,
    conversation: Option<String>,
    clear_epoch: Option<String>,
    run_id: Option<String>,
    task_version: Option<String>,
    task_list: serde_json::Value,
    child_writer: Option<ChildActorRuntimeWrite>,
}

tokio::task_local! {
    static TASK_UPDATE_BASE: TaskUpdateBase;
    static TASK_EDIT: bamboo_domain::TaskRequestGuard;

}

/// Narrow the existing status writer to the precise Root the owner reviewed.
/// The ordinary runtime writer keeps its original actor and version checks.
pub async fn with_task_edit_guard<T>(
    guard: bamboo_domain::TaskRequestGuard,
    commit: impl Future<Output = T>,
) -> T {
    TASK_EDIT.scope(guard, commit).await
}

pub(super) fn validate_task_edit_guard(session: &Session) -> io::Result<()> {
    if TASK_EDIT
        .try_with(|guard| !guard.matches(session))
        .unwrap_or(false)
    {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            SessionAuthorityConflict("Task approval changed".into()),
        ));
    }
    Ok(())
}

pub(crate) async fn with_task_status_update_base<T>(
    expected: &Session,
    child_writer: Option<&ChildActorRuntimeWrite>,
    commit: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    let base = TaskUpdateBase {
        id: expected.id.clone(),
        kind: expected.kind,
        created_at: expected.created_at,
        parent_id: expected.parent_session_id.clone(),
        root_id: expected.root_session_id.clone(),
        authority: expected.authority_identity.clone(),
        conversation: expected
            .conversation_reset_sha256()
            .map_err(io::Error::other)?,
        clear_epoch: expected
            .metadata
            .get(super::SIDE_CHAT_CLEAR_EPOCH_KEY)
            .cloned(),
        run_id: expected
            .agent_runtime_state
            .as_ref()
            .map(|state| state.run_id.clone()),
        task_version: expected.task_list_version_meta(),
        task_list: serde_json::to_value(&expected.task_list).map_err(io::Error::other)?,
        child_writer: child_writer.cloned(),
    };
    TASK_UPDATE_BASE.scope(base, commit).await
}

pub(super) fn task_status_update_child_writer() -> Option<ChildActorRuntimeWrite> {
    TASK_UPDATE_BASE
        .try_with(|base| base.child_writer.clone())
        .ok()
        .flatten()
}

pub(crate) fn validate_task_status_update_base(
    id: &str,
    current: Option<&Session>,
) -> io::Result<()> {
    TASK_UPDATE_BASE
        .try_with(|base| {
            if base.id != id {
                return Ok(());
            }
            let changed = || {
                io::Error::new(
                    io::ErrorKind::WouldBlock,
                    SessionAuthorityConflict("Task status update base changed".into()),
                )
            };
            let current = current.ok_or_else(changed)?;
            if current.kind != base.kind
                || current.created_at != base.created_at
                || current.parent_session_id != base.parent_id
                || current.root_session_id != base.root_id
                || current.authority_identity != base.authority
                || current
                    .conversation_reset_sha256()
                    .map_err(io::Error::other)?
                    != base.conversation
                || current.metadata.get(super::SIDE_CHAT_CLEAR_EPOCH_KEY)
                    != base.clear_epoch.as_ref()
                || current
                    .agent_runtime_state
                    .as_ref()
                    .map(|state| &state.run_id)
                    != base.run_id.as_ref()
                || current.task_list_version_meta() != base.task_version
                || serde_json::to_value(&current.task_list).map_err(io::Error::other)?
                    != base.task_list
            {
                return Err(changed());
            }
            Ok(())
        })
        .unwrap_or(Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SessionStoreV2;
    use bamboo_domain::{Storage, TaskItem, TaskItemStatus, TaskList};

    #[tokio::test]
    async fn task_status_update_final_writer_checks_the_observed_base() {
        let directory = tempfile::tempdir().unwrap();
        let storage = SessionStoreV2::new(directory.path().to_path_buf())
            .await
            .unwrap();
        let now = chrono::Utc::now();
        let mut original = Session::new("task-status-writer-race", "model");
        original.set_task_list(TaskList {
            session_id: original.id.clone(),
            title: "Plan".into(),
            items: vec![TaskItem {
                id: "step".into(),
                description: "Check result".into(),
                ..Default::default()
            }],
            created_at: now,
            updated_at: now,
        });
        original.set_task_list_version_meta("1");
        storage.save_session(&original).await.unwrap();

        let mut concurrent = original.clone();
        concurrent.task_list.as_mut().unwrap().items[0].status = TaskItemStatus::InProgress;
        concurrent.set_task_list_version_meta("2");
        storage.save_runtime_state(&concurrent).await.unwrap();
        let mut stale_candidate = original.clone();
        stale_candidate.task_list.as_mut().unwrap().items[0].status = TaskItemStatus::Blocked;
        stale_candidate.set_task_list_version_meta("9");
        let error = with_task_status_update_base(
            &original,
            None,
            storage.save_runtime_state(&stale_candidate),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        let persisted = storage
            .load_runtime_control_plane(&original.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.task_list_version_meta().as_deref(), Some("2"));
        assert_eq!(
            persisted.task_list.unwrap().items[0].status,
            TaskItemStatus::InProgress
        );
    }
}
