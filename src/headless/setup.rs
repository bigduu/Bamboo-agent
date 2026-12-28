//! Session admission for a single headless invocation. Check explicit flags
//! first. Only a resumed root can contribute an inherited model.
use super::{
    parse_permission_mode, AppState, HeadlessArgs, ModelSelection, PermissionMode, RunStage,
    Session, SessionKind, StreamResult,
};
use bamboo_agent_core::storage::Storage as _;
use bamboo_config::Config;
use bamboo_domain::{ProjectId, ProjectStatus};
use bamboo_engine::project_context::{ProjectContextResolver, SessionProjectIdentity};

pub(super) struct SessionSetup {
    pub(super) id: String,
    pub(super) config: Config,
    pub(super) models: ModelSelection,
    pub(super) permission: Option<PermissionMode>,
}

pub(super) async fn open(
    state: &AppState,
    args: &HeadlessArgs,
    terminal: &mut StreamResult,
) -> Result<SessionSetup, String> {
    terminal.enter(RunStage::ModelResolution);
    let config = state.config.read().await.clone();
    let mut models = ModelSelection::resolve(
        &config,
        &state.provider_registry,
        &args.model,
        &args.provider,
    )?;

    terminal.enter(RunStage::SessionSetup);
    let project = requested_project(state, args.project_id.as_deref())?;
    // Child actors read the shared checker too. Preserve an explicit override
    // even when it maps to the default persisted session mode.
    let permission = if let Some(raw) = args.permission_mode.as_deref() {
        let mode = parse_permission_mode(raw)?;
        state.permission_checker.set_permission_mode(mode);
        eprintln!("• permission mode: {raw}");
        Some(mode)
    } else {
        None
    };

    let id = if let Some(id) = &args.session {
        let existing = state
            .storage
            .load_session(id)
            .await
            .map_err(|e| format!("load session {id}: {e}"))?
            .ok_or_else(|| format!("session '{id}' not found"))?;
        if existing.kind != SessionKind::Root {
            return Err(format!("session '{id}' is not a root session"));
        }
        if let Some(requested) = &project {
            verify_membership(&existing, id, requested)?;
        }
        models.inherit(&config, &state.provider_registry, &existing)?;
        id.clone()
    } else {
        create_root(state, args, project.as_ref()).await?
    };
    Ok(SessionSetup {
        id,
        config,
        models,
        permission,
    })
}

fn requested_project(state: &AppState, raw: Option<&str>) -> Result<Option<ProjectId>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let id = raw
        .trim()
        .parse::<ProjectId>()
        .map_err(|_| format!("invalid --project-id '{raw}'"))?;
    let project = state
        .project_store
        .get(&id)
        .map_err(|error| format!("validate --project-id: {error}"))?;
    if project.status != ProjectStatus::Active {
        return Err(format!("Project '{id}' is archived"));
    }
    Ok(Some(id))
}

fn verify_membership(session: &Session, id: &str, requested: &ProjectId) -> Result<(), String> {
    let current = match ProjectContextResolver::session_project_identity(session) {
        SessionProjectIdentity::Assigned(project) if &project == requested => return Ok(()),
        SessionProjectIdentity::Assigned(project) => project.to_string(),
        SessionProjectIdentity::Unassigned => "Unassigned".to_owned(),
        SessionProjectIdentity::Invalid { raw, message } => {
            return Err(format!(
                "session '{id}' carries an invalid Project identity '{raw}': {message}"
            ));
        }
    };
    Err(format!(
        "session '{id}' belongs to Project {current}; --project-id cannot reassign it"
    ))
}

async fn create_root(
    state: &AppState,
    args: &HeadlessArgs,
    project: Option<&ProjectId>,
) -> Result<String, String> {
    let workspace = args
        .workspace
        .clone()
        .or_else(|| std::env::current_dir().ok());
    let display = workspace
        .as_deref()
        .map(bamboo_config::paths::path_to_display_string);
    let workspace = bamboo_server::project_context::validate_workspace_assignment(
        &state.project_store,
        project,
        display.as_deref(),
    )
    .map_err(|error| format!("validate headless workspace: {error}"))?;
    let mut title: String = args.prompt.chars().take(48).collect();
    if title.len() < args.prompt.len() {
        title.push('…');
    }

    let mut session = Session::new(uuid::Uuid::new_v4().to_string(), String::new());
    session.title = title;
    session.title_generated = true;
    if let Some(project) = project {
        session.set_project_id_meta(project.to_string());
    }
    // Skill selection precedes the first prompt refresh. Pin this validated
    // workspace so load_skill observes the same path as the session.
    if let Some(path) = workspace.as_deref() {
        let display = bamboo_config::paths::path_to_display_string(path);
        session.set_workspace_path_meta(display.clone());
        session.workspace = Some(display);
    }
    state
        .storage
        .save_session(&session)
        .await
        .map_err(|e| format!("save session: {e}"))?;
    state
        .session_store
        .save_session(&session)
        .await
        .map_err(|e| format!("index session: {e}"))?;
    Ok(session.id)
}
