//! Admission shared by the schedule API and the scheduler tool. Each caller
//! applies its own workflow authorization before reaching this boundary.
use super::ScheduleRunConfig;
use crate::project_context::{
    validate_workspace_assignment_with_resolver, ProjectWorkspaceValidationError,
};
use bamboo_agent_core::workspace_state::WorkspaceResolver;
use bamboo_domain::{ProjectId, ProjectStatus};
use bamboo_engine::model_config_helper::get_schedule_model_from_config;
use bamboo_llm::Config;
use bamboo_projects::{ProjectStore, ProjectStoreError};
use tokio::sync::RwLock;

#[derive(Debug, thiserror::Error)]
pub(crate) enum RunConfigError {
    #[error("run_config.project_id references archived Project {0}")]
    Archived(ProjectId),
    #[error("run_config.project_id is unavailable: {source}")]
    Project {
        id: ProjectId,
        source: ProjectStoreError,
    },
    #[error(transparent)]
    Workspace(#[from] ProjectWorkspaceValidationError),
    #[error("{0}")]
    Invalid(String),
}

pub(crate) async fn validate_run_config(
    mut run: ScheduleRunConfig,
    projects: &ProjectStore,
    resolver: &WorkspaceResolver,
    config: &RwLock<Config>,
) -> Result<ScheduleRunConfig, RunConfigError> {
    if let Some(id) = &run.project_id {
        let project = projects.get(id).map_err(|source| RunConfigError::Project {
            id: id.clone(),
            source,
        })?;
        if project.status != ProjectStatus::Active {
            return Err(RunConfigError::Archived(id.clone()));
        }
    }

    let workspace = validate_workspace_assignment_with_resolver(
        projects,
        run.project_id.as_ref(),
        run.workspace_path.as_deref(),
        resolver,
    )?;
    // Validate even an inherited Project path, but persist only an explicit
    // override. An omitted path must follow later changes to the Project.
    run.workspace_path = run
        .workspace_path
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .and_then(|_| {
            workspace
                .as_deref()
                .map(bamboo_config::paths::path_to_display_string)
        });

    if run.workflow_target.is_some() {
        if !run.auto_execute || run.task_message.is_some() {
            return Err(RunConfigError::Invalid(
                "workflow_target requires auto_execute: true and no task_message".into(),
            ));
        }
    } else if !run.auto_execute {
        return Ok(run);
    } else if run
        .task_message
        .as_deref()
        .is_none_or(|task| task.trim().is_empty())
    {
        return Err(RunConfigError::Invalid(
            "run_config.task_message is required when auto_execute is true".into(),
        ));
    }

    if run
        .model
        .as_deref()
        .is_none_or(|model| model.trim().is_empty())
    {
        let snapshot = config.read().await;
        get_schedule_model_from_config(&snapshot).map_err(|error| RunConfigError::Invalid(format!(
            "run_config.model not provided and no fast/default model configured for provider {}: {}",
            snapshot.provider, error
        )))?;
    }
    Ok(run)
}
