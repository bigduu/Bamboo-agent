use bamboo_domain::ResultContext;
use bamboo_skills::SessionSkillScope;
use std::path::PathBuf;

use actix_web::{web, HttpResponse};

use crate::app_state::AppState;
use crate::error::AppError;
use crate::handlers::settings::is_safe_workflow_name;

use super::sources::{
    legacy_workflow_catalog_entry_to_command, list_markdown_commands, list_mcp_tools_as_commands,
    list_prompt_presets_as_commands, safe_project_commands_dir, skill_catalog_entry_to_command,
};
use super::types::{CommandItem, CommandListResponse, GetCommandQuery, ListCommandsQuery};

fn markdown_sources(
    scope: &SessionSkillScope,
    app_state: &AppState,
) -> Vec<(PathBuf, &'static str)> {
    let mut sources = Vec::new();
    if let Some(workspace_path) = scope.workspace.as_ref() {
        if let Some(dir) = safe_project_commands_dir(workspace_path.to_string_lossy().as_ref()) {
            sources.push((dir, "workspace"));
        }
    }
    if let Some((project_id, _)) = scope.project.as_ref() {
        sources.push((
            app_state.project_store.paths().commands_dir(project_id),
            "project",
        ));
    }
    sources.push((
        bamboo_config::paths::commands_dir_in(&app_state.app_data_dir),
        "global",
    ));

    sources
}

fn prompt_response(command: CommandItem, arguments: &str) -> HttpResponse {
    let template = command.metadata["prompt"].as_str().unwrap_or_default();
    HttpResponse::Ok().json(serde_json::json!({
        "id": command.id,
        "name": command.name,
        "content": template.replace("$ARGUMENTS", arguments),
        "type": command.command_type,
        "metadata": command.metadata,
    }))
}

async fn session_resource_context(
    app_state: &AppState,
    session_id: Option<&str>,
    legacy_workspace_path: Option<&str>,
) -> Result<SessionSkillScope, AppError> {
    AppError::bad_request_if(
        legacy_workspace_path.is_some_and(|value| !value.trim().is_empty()),
        "workspace_path is deprecated; provide session_id so workspace access is session-bound",
    )?;
    let Some(session_id) = session_id.and_then(bamboo_domain::trim_nonempty) else {
        return Ok(SessionSkillScope {
            workspace: None,
            project: None,
        });
    };
    let session = app_state
        .load_session(session_id)
        .await
        .ok_or_else(|| AppError::NotFound(format!("Session '{session_id}'")))?;
    let project_id = crate::project_context::resource_project_id(&session)?;
    let persisted_workspace = crate::project_context::session_workspace_override(&session);
    let workspace = crate::project_context::validate_workspace_assignment_with_resolver(
        &app_state.project_store,
        project_id.as_ref(),
        persisted_workspace.as_deref(),
        &app_state.workspace_resolver,
    )
    .map_err(crate::project_context::ProjectWorkspaceValidationError::into_resource_error)?;
    let project = if let Some(id) = project_id {
        app_state
            .project_store
            .get(&id)
            .map_err_context("Assigned Project is unavailable", AppError::BadRequest)?;
        let home = app_state.project_store.paths().project_home(&id);
        Some((id, home))
    } else {
        None
    };
    Ok(SessionSkillScope { workspace, project })
}

async fn scoped_skill_store(
    app_state: &AppState,
    context: &SessionSkillScope,
) -> Result<std::sync::Arc<bamboo_skills::SkillStore>, AppError> {
    context
        .store(&app_state.skill_manager)
        .await
        .map_err_context("Invalid session resource scope", AppError::BadRequest)
}

/// Lists all available commands from workflows, skills, and MCP tools.
pub async fn list_commands(
    app_state: web::Data<AppState>,
    query: web::Query<ListCommandsQuery>,
) -> Result<HttpResponse, AppError> {
    let context = session_resource_context(
        app_state.get_ref(),
        query.session_id.as_deref(),
        query.workspace_path.as_deref(),
    )
    .await?;

    let mut commands = Vec::new();
    for (dir, source) in markdown_sources(&context, &app_state) {
        commands.extend(list_markdown_commands(&dir, source).await);
    }
    commands.extend(list_prompt_presets_as_commands(&app_state.app_data_dir).await);

    let store = scoped_skill_store(app_state.get_ref(), &context).await?;
    let (skill_catalog, workflow_catalog) = store.command_catalog_snapshots().await;
    commands.extend(
        skill_catalog
            .entries
            .into_iter()
            .filter_map(|entry| skill_catalog_entry_to_command(&entry)),
    );
    commands.extend(
        workflow_catalog
            .entries
            .into_iter()
            .filter_map(|entry| legacy_workflow_catalog_entry_to_command(&entry)),
    );
    commands.extend(list_mcp_tools_as_commands(app_state.get_ref()));

    commands.sort_by(|left, right| {
        left.name
            .cmp(&right.name)
            .then_with(|| left.command_type.cmp(&right.command_type))
    });
    commands.dedup_by(|a, b| a.name == b.name && a.command_type == b.command_type);
    Ok(HttpResponse::Ok().json(CommandListResponse {
        total: commands.len(),
        commands,
    }))
}

/// Retrieves a specific command by type and ID.
pub async fn get_command(
    app_state: web::Data<AppState>,
    path: web::Path<(String, String)>,
    query: web::Query<GetCommandQuery>,
) -> Result<HttpResponse, AppError> {
    let (command_type, id) = path.into_inner();
    let context = session_resource_context(
        app_state.get_ref(),
        query.session_id.as_deref(),
        query.workspace_path.as_deref(),
    )
    .await?;

    match command_type.as_str() {
        "prompt" => {
            let arguments = query.arguments.as_deref().unwrap_or_default();
            for (dir, source) in markdown_sources(&context, &app_state) {
                if let Some(command) = list_markdown_commands(&dir, source)
                    .await
                    .into_iter()
                    .find(|command| command.name == id)
                {
                    return Ok(prompt_response(command, arguments));
                }
            }
            list_prompt_presets_as_commands(&app_state.app_data_dir)
                .await
                .into_iter()
                .find(|command| command.name == id)
                .map(|command| prompt_response(command, arguments))
                .ok_or_else(|| AppError::NotFound(format!("Prompt command {id} not found")))
        }
        "workflow" => {
            AppError::bad_request_if(!is_safe_workflow_name(&id), "Invalid workflow name")?;

            let store = scoped_skill_store(app_state.get_ref(), &context).await?;
            let filepath = store
                .get_legacy_workflow_source(&id)
                .await
                .map_err(|_| AppError::NotFound(format!("Workflow {id} not found")))?;
            let content = bamboo_skills::legacy::read_legacy_markdown_workflow(&filepath)
                .await
                .map_err(|_| AppError::NotFound(format!("Workflow {id} not found")))?;

            Ok(HttpResponse::Ok().json(serde_json::json!({
                "id": format!("workflow-{id}"),
                "name": id,
                "content": content,
                "type": "workflow"
            })))
        }
        "skill" => {
            let store = scoped_skill_store(app_state.get_ref(), &context).await?;
            match store.get_skill(&id).await {
                Ok(skill) => Ok(HttpResponse::Ok().json(skill)),
                Err(error) => Err(AppError::NotFound(format!("Skill {id} not found: {error}"))),
            }
        }
        "mcp" => Err(AppError::NotFound(
            "MCP tools do not support content retrieval".to_string(),
        )),
        _ => Err(AppError::NotFound(format!(
            "Unknown command type: {command_type}"
        ))),
    }
}

/// Configures command-related routes.
pub fn config(cfg: &mut web::ServiceConfig) {
    cfg.route("/commands", web::get().to(list_commands)).route(
        "/commands/{command_type}/{id:.*}",
        web::get().to(get_command),
    );
}
