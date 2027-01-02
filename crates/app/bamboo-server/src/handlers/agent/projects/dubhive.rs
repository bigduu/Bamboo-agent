//! Owner-only bridge to local Dubhive registrations. Only the Client edits
//! its journal. Never send local settings to the board or accept a launcher
//! or workspace path from a web request.
use super::{project_read_response, AppState, ProjectId, ProjectStatus};
use crate::error::request_error;
use actix_web::http::StatusCode;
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
    request_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "Dubhive Client unavailable",
    )
}

fn stale() -> actix_web::Error {
    request_error(StatusCode::CONFLICT, "Reload Dubhive Client bindings")
}

// Only Bamboo chooses the data directory and ACP executable. The child owns
// the embedded server, device journals and background dispatch loops.
struct Channel {
    child: tokio::process::Child,
    input: tokio::process::ChildStdin,
    output: tokio::io::BufReader<tokio::process::ChildStdout>,
}

pub(crate) struct Hub {
    home: PathBuf,
    bamboo: PathBuf,
    channel: std::sync::Arc<tokio::sync::Mutex<Option<Channel>>>,
    public_listener: std::sync::atomic::AtomicBool,
}

impl Hub {
    pub(crate) fn new(dir: &std::path::Path) -> Self {
        // Bamboo's persistent ACP protocol forbids storing sessions inside
        // its settings or session trees. Give each Host a private sibling.
        let bamboo = dir.canonicalize().unwrap_or_else(|_| dir.to_path_buf());
        let mut name = bamboo.file_name().unwrap_or_default().to_owned();
        name.push(".dubhive");
        Self {
            home: bamboo.with_file_name(name),
            bamboo,
            channel: Default::default(),
            public_listener: Default::default(),
        }
    }

    pub(crate) fn set_listeners(&self, addresses: &[std::net::SocketAddr]) {
        self.public_listener.store(
            addresses.iter().any(|a| !a.ip().is_loopback()),
            std::sync::atomic::Ordering::Release,
        );
    }

    // Tool invocations can outlive their originating HTTP request. Shared
    // device access requires authenticated ingress on non-local listeners.
    pub(crate) fn shares_device(&self, config: &bamboo_llm::Config) -> bool {
        !self
            .public_listener
            .load(std::sync::atomic::Ordering::Acquire)
            || crate::handlers::settings::remote_credentials_required(config)
    }

    pub(crate) fn has_devices(&self) -> bool {
        self.home.join("client/profiles").is_dir()
    }

    fn start(&self) -> Result<Channel, ()> {
        let child = tokio::process::Command::new(executable().ok_or(())?)
            .arg("lotus-host")
            .env("DUBHIVE_LOTUS_HOME", &self.home)
            .env("BAMBOO_DATA_DIR", &self.bamboo)
            .env(
                "DUBHIVE_LOTUS_BAMBOO",
                std::env::current_exe().map_err(|_| ())?,
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| ())?;
        Self::connect(child)
    }

    fn connect(mut child: tokio::process::Child) -> Result<Channel, ()> {
        let input = child.stdin.take().ok_or(())?;
        let output = tokio::io::BufReader::new(child.stdout.take().ok_or(())?);
        Ok(Channel {
            child,
            input,
            output,
        })
    }

    // Cancellation before admission is harmless. Once written, drain this
    // request's response even if the caller disconnects or stops waiting.
    pub(crate) async fn call(self: &std::sync::Arc<Self>, input: Value) -> Result<Value, bool> {
        let mut data = serde_json::to_vec(&input).map_err(|_| false)?;
        data.push(b'\n');
        let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
        let mut lock = tokio::time::timeout_at(deadline, self.channel.clone().lock_owned())
            .await
            .map_err(|_| false)?;
        let mut channel = match lock.take() {
            Some(mut ch) => match ch.child.try_wait() {
                Ok(None) => ch,
                _ => self.start().map_err(|_| false)?,
            },
            None => self.start().map_err(|_| false)?,
        };
        let owner = self.clone();
        let task = tokio::spawn(async move {
            match tokio::time::timeout(Duration::from_secs(120), channel.exchange(&data)).await {
                Ok(Ok(answer)) => {
                    *lock = Some(channel);
                    answer.get("ok").cloned().ok_or(true)
                }
                _ => {
                    // A broken stream has no reliable framing. Resume paired
                    // devices on a fresh host, without replaying a mutation.
                    let _ = channel.child.kill().await;
                    *lock = owner.start().ok();
                    Err(false)
                }
            }
        });
        tokio::time::timeout_at(deadline, task)
            .await
            .map_err(|_| false)?
            .map_err(|_| false)?
    }
}

impl Channel {
    async fn exchange(&mut self, data: &[u8]) -> std::io::Result<Value> {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt};
        self.input.write_all(data).await?;
        let mut line = String::new();
        (&mut self.output)
            .take(2_097_152)
            .read_line(&mut line)
            .await?;
        if !line.ends_with('\n') {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        let value: Value = serde_json::from_str(&line).map_err(std::io::Error::other)?;
        if value.get("ok").is_none() && value["error"] != true {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        Ok(value)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Workspace {
    Open {
        embedded: bool,
    },
    Add {
        name: String,
        web: String,
        server: String,
        pin: String,
        code: String,
    },
    Remove {
        profile: String,
        device_id: String,
    },
}

pub(crate) async fn workspace(
    state: web::Data<AppState>,
    request: HttpRequest,
    action: web::Json<Workspace>,
) -> actix_web::Result<HttpResponse> {
    crate::handlers::owner_access::require_owner(&state, &request).await?;
    let origin = request
        .headers()
        .get("origin")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let local = url::Url::parse(origin).ok().is_some_and(|url| {
        url.scheme() == "http"
            && matches!(url.host_str(), Some("127.0.0.1" | "localhost"))
            && url.origin().ascii_serialization() == origin
            && url.port().is_some()
            && request.headers().get("host").and_then(|v| v.to_str().ok())
                == origin.strip_prefix("http://")
    });
    if !request.peer_addr().is_some_and(|p| p.ip().is_loopback())
        || (!origin.is_empty()
            && !local
            && !matches!(
                origin,
                "tauri://localhost" | "http://tauri.localhost" | "https://tauri.localhost"
            ))
    {
        return Err(request_error(
            StatusCode::FORBIDDEN,
            "Local Lotus owner required",
        ));
    }
    let mut input = json!(&*action);
    if matches!(&*action, Workspace::Open { embedded: true }) {
        if !local {
            return Err(request_error(
                StatusCode::FORBIDDEN,
                "Local Lotus origin required",
            ));
        }
        input["origin"] = json!(origin);
    }
    let receipt =
        state
            .dubhive
            .call(input)
            .await
            .map_err(|conflict| if conflict { stale() } else { unavailable() })?;
    Ok(project_read_response().json(receipt))
}

pub(crate) async fn list(
    state: web::Data<AppState>,
    request: HttpRequest,
) -> actix_web::Result<HttpResponse> {
    crate::handlers::owner_access::require_owner(&state, &request).await?;
    let projects = state.project_store.list().map_err(|_| unavailable())?;
    let mut clients = Vec::new();
    let snapshot = state
        .dubhive
        .call(json!({"op":"list"}))
        .await
        .map_err(|_| unavailable())?;
    let registrations: Vec<Client> =
        serde_json::from_value(snapshot["clients"].clone()).map_err(|_| unavailable())?;
    let assigned: std::collections::HashSet<_> = registrations
        .iter()
        .flat_map(|c| c.grants.iter().map(|g| g.project_id.clone()))
        .collect();
    for client in registrations {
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
                let active = p.status == ProjectStatus::Active
                    && p.project_path.is_some()
                    && !assigned.contains(&p.id);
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
    // Keep removed or archived projects selectable only for revocation.
    let mut local: Vec<_> = projects
        .iter()
        .filter(|p| {
            assigned.contains(&p.id)
                || (p.status == ProjectStatus::Active && p.project_path.is_some())
        })
        .map(|p| json!({"id":p.id, "name":p.name}))
        .collect();
    for id in assigned {
        if !projects.iter().any(|p| p.id == id) {
            local.push(json!({"id":id, "name":id}));
        }
    }
    Ok(project_read_response().json(json!({
        "clients":clients, "instances":snapshot["instances"], "local_projects":local
    })))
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
    let receipt = state
        .dubhive
        .call(json!({"op":"bind","change":command}))
        .await
        .map_err(|conflict| if conflict { stale() } else { unavailable() })?;
    let key = receipt["key"].as_str().ok_or_else(stale)?;
    if key.is_empty() == change.expected.is_empty() {
        return Err(stale());
    }
    Ok(project_read_response().json(json!({"key":key})))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[actix_web::test]
    async fn public_anonymous_listener_cannot_use_shared_device_grants() {
        let dir = tempfile::tempdir().unwrap();
        let hub = Hub::new(dir.path());
        let mut config = bamboo_llm::Config::default();
        let local = "127.0.0.1:1234".parse().unwrap();
        hub.set_listeners(&[local]);
        assert!(hub.shares_device(&config));
        hub.set_listeners(&[local, "[::]:1234".parse().unwrap()]);
        assert!(!hub.shares_device(&config));
        config
            .access_control
            .get_or_insert_with(Default::default)
            .password_enabled = true;
        assert!(hub.shares_device(&config));
        config.access_control = None;
        assert!(!hub.shares_device(&config));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelled_control_call_drains_its_reply_and_preserves_the_host() {
        let dir = tempfile::tempdir().unwrap();
        let hub = std::sync::Arc::new(Hub::new(dir.path()));
        let child = tokio::process::Command::new("/bin/sh")
            .current_dir(dir.path())
            .args([
                "-c",
                r#"read first; touch started; while [ ! -e release ]; do sleep .01; done
echo '{"ok":"first"}'; read second; echo '{"ok":"second"}'; read last"#,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id();
        *hub.channel.lock().await = Some(Hub::connect(child).unwrap());
        let first = hub.clone();
        let task = tokio::spawn(async move { first.call(json!({"op":"list"})).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !dir.path().join("started").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        std::fs::write(dir.path().join("release"), []).unwrap();
        assert_eq!(hub.call(json!({"op":"list"})).await.unwrap(), "second");
        assert_eq!(hub.channel.lock().await.as_ref().unwrap().child.id(), pid);
    }

    use actix_web::{
        http::{header, StatusCode},
        test,
    };

    #[actix_web::test]
    async fn each_host_keeps_private_acp_data_outside_its_settings_tree() {
        let parent = tempfile::tempdir().unwrap();
        let first = Hub::new(&parent.path().join("alpha"));
        let second = Hub::new(&parent.path().join("beta"));
        assert_ne!(first.home, second.home);
        assert!(!first.home.starts_with(&first.bamboo));
        assert!(!first.has_devices());
        std::fs::create_dir_all(first.home.join("client/profiles")).unwrap();
        assert!(first.has_devices());
        assert!(!second.has_devices());
    }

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
