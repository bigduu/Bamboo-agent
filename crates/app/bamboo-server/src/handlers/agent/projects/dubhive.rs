//! Owner-only bridge to local Dubhive registrations. Only the Client edits
//! its journal. Never send local settings to the board or accept a launcher
//! or workspace path from a web request.
use super::{project_read_response, AppState, ProjectId, ProjectStatus};
use actix_web::{web, HttpRequest, HttpResponse};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::PathBuf, process::Stdio, time::Duration};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Client {
    profile: String,
    device_id: String,
    name: String,
    workspace: String,
    project_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Change {
    profile: String,
    device_id: String,
    expected: String,
    project_id: String,
}

fn executable() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("BAMBOO_DUBHIVE_CLI") {
        let path = PathBuf::from(path);
        return (path.is_absolute() && path.is_file()).then_some(path);
    }
    let name = format!("dubhive{}", std::env::consts::EXE_SUFFIX);
    let sibling = std::env::current_exe().ok()?.with_file_name(&name);
    if sibling.is_file() {
        return Some(sibling);
    }
    let local = std::env::home_dir()?.join(".local/bin").join(name);
    local.is_file().then_some(local)
}

fn unavailable() -> actix_web::Error {
    actix_web::error::ErrorServiceUnavailable("Dubhive Client unavailable")
}

fn stale() -> actix_web::Error {
    actix_web::error::ErrorConflict("Reload Dubhive Client bindings")
}

async fn run(update: Option<Value>) -> actix_web::Result<Vec<Client>> {
    let mut cmd = tokio::process::Command::new(executable().ok_or_else(unavailable)?);
    cmd.arg("bamboo-project")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some(change) = update {
        cmd.arg("--apply-json").arg(change.to_string());
    } else {
        cmd.arg("--list-json");
    }
    let result = tokio::time::timeout(Duration::from_secs(8), cmd.output())
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?;
    if result.status.code() == Some(3) {
        return Err(stale());
    }
    if !result.status.success() {
        return Err(unavailable());
    }
    serde_json::from_slice(&result.stdout).map_err(|_| unavailable())
}

fn choices(state: &AppState, client: &Client) -> actix_web::Result<Vec<Value>> {
    let owners = state
        .project_store
        .find_workspace_owners_for_path(&client.workspace)
        .map_err(|_| stale())?;
    Ok(owners
        .into_iter()
        .filter(|p| p.status == ProjectStatus::Active)
        .map(|p| json!({"id":p.id,"name":p.name}))
        .collect())
}

pub(crate) async fn list(
    state: web::Data<AppState>,
    request: HttpRequest,
) -> actix_web::Result<HttpResponse> {
    crate::handlers::owner_access::require_owner(&state, &request).await?;
    let mut clients = Vec::new();
    for client in run(None).await? {
        let projects = choices(&state, &client)?;
        clients.push(
            json!({"profile":client.profile, "device_id": client.device_id,
            "name":client.name, "project_id":client.project_id, "projects": projects}),
        );
    }
    Ok(project_read_response().json(json!({"clients":clients})))
}

pub(crate) async fn bind(
    state: web::Data<AppState>,
    request: HttpRequest,
    change: web::Json<Change>,
) -> actix_web::Result<HttpResponse> {
    crate::handlers::owner_access::require_owner(&state, &request).await?;
    let client = run(None)
        .await?
        .into_iter()
        .find(|c| {
            c.profile == change.profile
                && c.device_id == change.device_id
                && c.project_id == change.expected
        })
        .ok_or_else(stale)?;
    if !change.project_id.is_empty() {
        let id = ProjectId::parse(change.project_id.clone()).map_err(|_| stale())?;
        if !choices(&state, &client)?
            .iter()
            .any(|p| p["id"] == id.as_str())
        {
            return Err(stale());
        }
    }
    let saved = run(Some(
        json!({"client": &client, "project_id":change.project_id}),
    ))
    .await?;
    if !matches!(saved.as_slice(), [c] if c.profile == client.profile && c.device_id == client.device_id
        && c.workspace == client.workspace && c.project_id == change.project_id)
    {
        return Err(stale());
    }
    Ok(project_read_response().json(json!({"project_id":change.project_id})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{
        http::{header, StatusCode},
        test,
    };

    #[actix_web::test]
    async fn bindings_require_an_owner_and_only_offer_current_workspace_projects() {
        let home = tempfile::tempdir().unwrap();
        let state = AppState::test_data(home.path()).await;
        let remote = || {
            test::TestRequest::default()
                .peer_addr("192.0.2.1:5700".parse().unwrap())
                .insert_header((header::HOST, "bamboo.example.com"))
                .to_http_request()
        };
        let request = json!({"profile":"","device_id":"device","expected":"","project_id":""});
        let mut forged = request.clone();
        forged["workspace"] = json!("/tmp");
        assert!(serde_json::from_value::<Change>(forged).is_err());
        let change = web::Json(serde_json::from_value(request).unwrap());
        for response in [
            list(state.clone(), remote()).await,
            bind(state.clone(), remote(), change).await,
        ] {
            assert_eq!(
                response.unwrap_err().as_response_error().status_code(),
                StatusCode::FORBIDDEN
            );
        }

        let workspace = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let create = |name: &str, path: &tempfile::TempDir| {
            state
                .project_store
                .create_with_project_path(name, None, path.path().to_string_lossy(), vec![])
                .unwrap()
        };
        let selected = create("alpha", &workspace);
        create("beta", &other);
        let client = Client {
            name: "QA".into(),
            profile: String::new(),
            device_id: "device".into(),
            project_id: String::new(),
            workspace: workspace.path().to_string_lossy().into_owned(),
        };
        assert_eq!(
            choices(&state, &client).unwrap(),
            vec![json!({"id":selected.id,"name":"alpha"})]
        );
        state
            .project_store
            .archive(&selected.id, selected.revision)
            .unwrap();
        assert!(choices(&state, &client).unwrap().is_empty());
        state.shutdown().await;
    }
}
