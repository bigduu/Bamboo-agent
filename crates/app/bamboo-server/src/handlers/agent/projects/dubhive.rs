//! Owner-only bridge to local Dubhive registrations. Only the Client edits
//! its journal. Never send local settings to the board or accept a launcher
//! or workspace path from a web request.
use super::{project_read_response, AppState, ProjectId, ProjectStatus};
use actix_web::{web, HttpRequest, HttpResponse};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::PathBuf, process::Stdio, time::Duration};

use tokio::io::AsyncWriteExt;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Client {
    profile: String,
    device_id: String,
    name: String,
    server: String,
    targets: Vec<Target>,
    grants: Vec<Grant>,
}

#[derive(Deserialize)]
struct Target {
    id: String,
    binding_id: Option<String>,
    name: String,
}

#[derive(Deserialize)]
struct Grant {
    target_id: String,
    project_id: ProjectId,
    key: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Change {
    profile: String,
    device_id: String,
    target_id: String,
    project_id: ProjectId,
    expected: String,
}

// Only the paired Client supplies the origin. Hub responses supply IDs only.
fn runtime_url(server: &str, target: &Target) -> Option<String> {
    let mut url = url::Url::parse(server).ok()?;
    let local = matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost"));
    if !(url.scheme() == "https" || (local && url.scheme() == "http"))
        || url.origin().ascii_serialization() != server
    {
        return None;
    }
    let binding = target.binding_id.as_deref()?;
    uuid::Uuid::parse_str(binding).ok()?;
    uuid::Uuid::parse_str(&target.id).ok()?;
    url.query_pairs_mut()
        .append_pair("project", &target.id)
        .append_pair("view", "devices")
        .append_pair("device", binding);
    Some(url.to_string())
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

async fn run<T: serde::de::DeserializeOwned>(update: Option<Value>) -> actix_web::Result<T> {
    let flag = if update.is_some() {
        "--bamboo-edit"
    } else {
        "--bamboo-list"
    };
    invoke(&["native-projects", flag], update)
        .await
        .map_err(|conflict| if conflict { stale() } else { unavailable() })
}

pub(crate) async fn tickets(input: Value) -> Result<Value, ()> {
    invoke(&["native-tickets"], Some(input))
        .await
        .map_err(|_| ())
}

async fn invoke<T: serde::de::DeserializeOwned>(
    args: &[&str],
    update: Option<Value>,
) -> Result<T, bool> {
    let mut cmd = tokio::process::Command::new(executable().ok_or(false)?);
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    // The Hub sees grant keys and labels only. Keep paths out of process listings.
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let mut child = cmd.spawn()?;
        if let (Some(mut input), Some(change)) = (child.stdin.take(), update) {
            input.write_all(&serde_json::to_vec(&change)?).await?;
        }
        child.wait_with_output().await
    })
    .await
    .map_err(|_| false)?
    .map_err(|_| false)?;
    if result.status.code() == Some(3) {
        return Err(true);
    }
    if !result.status.success() {
        return Err(false);
    }
    serde_json::from_slice(&result.stdout).map_err(|_| false)
}

pub(crate) async fn list(
    state: web::Data<AppState>,
    request: HttpRequest,
) -> actix_web::Result<HttpResponse> {
    crate::handlers::owner_access::require_owner(&state, &request).await?;
    let projects = state.project_store.list().map_err(|_| unavailable())?;
    let mut clients = Vec::new();
    for client in run::<Vec<Client>>(None).await? {
        let mut targets = client.targets;
        // An operator must be able to revoke a local grant after the Hub
        // has detached this runtime from the target project.
        for grant in &client.grants {
            if !targets.iter().any(|t| t.id == grant.target_id) {
                targets.push(Target {
                    id: grant.target_id.clone(),
                    name: String::new(),
                    binding_id: None,
                });
            }
        }
        for target in targets {
            let mut options = Vec::new();
            for p in &projects {
                let grant = client.grants.iter().find(|g| g.project_id == p.id);
                let active = p.status == ProjectStatus::Active && p.project_path.is_some();
                if grant.map_or(active && !target.name.is_empty(), |g| {
                    g.target_id == target.id
                }) {
                    options.push(json!({"id":p.id,"name":p.name,"key":grant.map(|g|&g.key)}));
                }
            }
            for g in client.grants.iter().filter(|g| g.target_id == target.id) {
                if !projects.iter().any(|p| p.id == g.project_id) {
                    options.push(json!({"id":g.project_id,"name":g.project_id,"key":g.key}));
                }
            }
            clients.push(
                json!({"profile":client.profile,"device_id":client.device_id,
                "name":client.name,"target_id":target.id,"target_name":target.name,
                "target_url":runtime_url(&client.server,&target),"projects":options}),
            );
        }
    }
    Ok(project_read_response().json(json!({"clients":clients})))
}

pub(crate) async fn bind(
    state: web::Data<AppState>,
    request: HttpRequest,
    change: web::Json<Change>,
) -> actix_web::Result<HttpResponse> {
    crate::handlers::owner_access::require_owner(&state, &request).await?;
    let mut command = json!(&*change);
    if change.expected.is_empty() {
        let project = state
            .project_store
            .get(&change.project_id)
            .map_err(|_| stale())?;
        if project.status != ProjectStatus::Active {
            return Err(stale());
        }
        command["workspace"] = json!(project.project_path.ok_or_else(stale)?);
        command["name"] = json!(project.name);
    }
    let receipt: Value = run(Some(command)).await?;
    let key = receipt["key"].as_str().ok_or_else(stale)?;
    if key.is_empty() == change.expected.is_empty() {
        return Err(stale());
    }
    Ok(project_read_response().json(json!({"key":key})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{
        http::{header, StatusCode},
        test,
    };

    #[actix_web::test]
    async fn runtime_links_use_only_the_paired_origin_and_scoped_device() {
        let target = Target {
            id: uuid::Uuid::new_v4().to_string(),
            name: "Example".into(),
            binding_id: Some(uuid::Uuid::new_v4().to_string()),
        };
        for origin in [
            "http://remote.example",
            "https://user@hub.example",
            "https://hub.example/path",
            "file:///tmp",
        ] {
            assert!(runtime_url(origin, &target).is_none());
        }
        let link = runtime_url("http://127.0.0.1:4317", &target).unwrap();
        assert_eq!(
            link,
            format!(
                "http://127.0.0.1:4317/?project={}&view=devices&device={}",
                target.id,
                target.binding_id.unwrap()
            )
        );
    }

    #[actix_web::test]
    async fn grants_require_an_owner_and_reject_client_supplied_paths() {
        let home = tempfile::tempdir().unwrap();
        let state = AppState::test_data(home.path()).await;
        let remote = || {
            test::TestRequest::default()
                .peer_addr("192.0.2.1:5700".parse().unwrap())
                .insert_header((header::HOST, "bamboo.example.com"))
                .to_http_request()
        };
        let request = json!({"profile":"","device_id":"device","expected":"","project_id":"abc","target_id":"target"});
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

        state.shutdown().await;
    }
}
