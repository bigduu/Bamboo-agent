//! Owner-only, opt-in LAN pairing. The session belongs to one AppState,
//! independent of persistent SSH node configuration and ordinary listeners.
mod host;
mod offer;
#[cfg(test)]
mod tests;
mod transport;
mod worker;

use crate::{app_state::AppState, AppError};
use actix_web::{http::header, web, HttpRequest, HttpResponse};
use bamboo_domain::PermissionMode;
use host::Host;
use offer::Offer;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::net::Ipv4Addr;
use tokio::sync::Mutex;
use uuid::Uuid;
use worker::{Join, Worker};

fn error(reason: &'static str) -> AppError {
    AppError::BadRequest(reason.into())
}

struct Task(tokio::task::JoinHandle<()>);
impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    label: String,
    mode: PermissionMode,
}

impl Hello {
    fn valid(&self) -> bool {
        !self.label.is_empty()
            && self.label.trim() == self.label
            && self.label.chars().count() <= 48
            && self
                .label
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_'))
            && matches!(
                self.mode,
                PermissionMode::Default
                    | PermissionMode::Plan
                    | PermissionMode::AcceptEdits
                    | PermissionMode::BypassPermissions
            )
    }
}

struct Admission {
    id: String,
    hello: Hello,
    code: String,
    claim: tokio::sync::oneshot::Sender<tokio::sync::oneshot::Sender<transport::Connection>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    mode: PermissionMode,
    mailbox: String,
    cluster: String,
    certificate: String,
    port: u16,
    token: String,
}

fn valid_cluster(s: &str) -> bool {
    s.len() <= 64
        && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

#[derive(Default)]
pub(crate) struct Pairing {
    state: Mutex<State>,
    discovery: Mutex<()>,
}

struct State {
    revision: Uuid,
    host: Option<Host>,
    invitation: Option<Offer>,
    worker: Option<Worker>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            revision: Uuid::new_v4(),
            host: None,
            invitation: None,
            worker: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
enum Action {
    Invite {
        address: Ipv4Addr,
        cluster: String,
        advertise: bool,
    },
    Cancel {},
    Approve {
        id: String,
        code: String,
    },
    Revoke {
        id: String,
    },
    Stop {},
    Join(Join),
    Leave {},
}

impl State {
    async fn stop(&mut self, app: &AppState) -> Result<(), AppError> {
        self.invitation = None;
        // When the listener itself triggers expiry, keep its task handle
        // alive through the final awaited inventory update.
        let _retiring = self.host.take();
        app.external_child_runner
            .set_paired_routes(Vec::new(), Default::default())
            .await
            .map_err(|_| error("Could not clear paired routes"))
    }

    async fn refresh(&mut self, app: &AppState) -> Result<(), AppError> {
        if self.host.as_ref().is_some_and(Host::stopped) {
            self.revision = Uuid::new_v4();
            self.stop(app).await?;
        } else if self.invitation.as_ref().is_some_and(Offer::expired) {
            self.invitation = None;
            self.revision = Uuid::new_v4();
        }
        Ok(())
    }

    async fn snapshot(&self) -> HttpResponse {
        let host = match &self.host {
            Some(h) => h.status().await,
            None => Value::Null,
        };
        let invitation = match &self.invitation {
            Some(i) => i.status().await,
            None => Value::Null,
        };
        response(
            json!({"revision":self.revision,"addresses":transport::addresses(),"host":host,"invitation":invitation,"worker":self.worker.as_ref().map(Worker::status)}),
        )
    }

    async fn apply(
        &mut self,
        app: &web::Data<AppState>,
        revision: Uuid,
        action: Action,
    ) -> Result<(), AppError> {
        if revision != self.revision {
            return Err(AppError::ConfigFieldConflict);
        }
        // A failed confirmation consumes the invitation too. Invalidate the
        // snapshot before performing mutations, even on partial failures.
        self.revision = Uuid::new_v4();
        match action {
            Action::Invite {
                address,
                cluster,
                advertise,
            } => {
                if self.invitation.is_some()
                    || self
                        .host
                        .as_ref()
                        .is_some_and(|h| h.cluster != cluster || h.address != address || h.full())
                {
                    return Err(AppError::ConfigFieldConflict);
                }
                if !valid_cluster(&cluster) || !transport::addresses().contains(&address) {
                    return Err(error(
                        "Select a local private interface and a valid cluster name",
                    ));
                }
                let invitation = Offer::open(address, advertise).await?;
                if self.host.is_none() {
                    let weak = std::sync::Arc::downgrade(&app.clone().into_inner());
                    let host = Host::new(address, cluster, weak).await?;
                    self.host = Some(host);
                }
                self.invitation = Some(invitation);
            }
            Action::Cancel {} => self.invitation = None,
            Action::Stop {} => {
                if self.host.is_none() {
                    return Err(AppError::ConfigFieldConflict);
                }
                self.stop(app).await?;
            }
            Action::Approve { id, code } => {
                let request = self
                    .invitation
                    .take()
                    .ok_or(AppError::ConfigFieldConflict)?
                    .confirm(&id, &code)
                    .await?;
                self.host
                    .as_mut()
                    .ok_or(AppError::ConfigFieldConflict)?
                    .approve(app, request)
                    .await?;
            }
            Action::Revoke { id } => {
                self.host
                    .as_mut()
                    .ok_or(AppError::ConfigFieldConflict)?
                    .revoke(app, &id)
                    .await?
            }
            Action::Join(join) => {
                if self.worker.is_some() {
                    return Err(AppError::ConfigFieldConflict);
                }
                self.worker = Some(Worker::start(app, join).await?);
            }
            Action::Leave {} => self.worker = None,
        }
        Ok(())
    }
}

async fn owner(app: &AppState, req: &HttpRequest) -> bool {
    let config = app.config.read().await;
    allowed(&config, req)
}

fn allowed(config: &bamboo_config::Config, req: &HttpRequest) -> bool {
    if crate::server::tailscale::is_ingress(req)
        || !req.peer_addr().is_some_and(|p| p.ip().is_loopback())
        || req
            .headers()
            .get(header::ORIGIN)
            .is_some_and(|o| !o.to_str().is_ok_and(crate::config::is_local_dev_origin))
    {
        return false;
    }
    crate::handlers::settings::authorize_manual_local_integration(req, config)
        && crate::handlers::agent::actor_snapshot::host_owner_for_config(config, req)
}

fn response(body: Value) -> HttpResponse {
    HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(body)
}

pub(crate) async fn status(
    app: web::Data<AppState>,
    req: HttpRequest,
) -> Result<HttpResponse, AppError> {
    if !owner(&app, &req).await {
        return Ok(HttpResponse::Unauthorized().finish());
    }
    let mut state = app.pairing.state.lock().await;
    state.refresh(&app).await?;
    Ok(state.snapshot().await)
}

pub(crate) async fn action(
    app: web::Data<AppState>,
    req: HttpRequest,
    name: web::Path<String>,
    body: web::Json<Value>,
) -> Result<HttpResponse, AppError> {
    if !owner(&app, &req).await {
        return Ok(HttpResponse::Unauthorized().finish());
    }
    let mut body = body.into_inner();
    let fields = body
        .as_object_mut()
        .ok_or_else(|| error("Invalid pairing request"))?;
    if name.as_str() == "discover" && fields.is_empty() {
        let _scan = app
            .pairing
            .discovery
            .try_lock()
            .map_err(|_| AppError::ConfigFieldConflict)?;
        let hosts = transport::discover()
            .await
            .map_err(|_| error("Local discovery unavailable"))?;
        return Ok(response(json!({"hosts":hosts})));
    }
    let revision = fields
        .remove("expected_revision")
        .and_then(|r| r.as_str()?.parse().ok())
        .ok_or(AppError::ConfigFieldConflict)?;
    let change = serde_json::from_value(json!({(name.into_inner()):body}))
        .map_err(|_| error("Invalid pairing request"))?;
    let mut state = app.pairing.state.lock().await;
    state.refresh(&app).await?;
    state.apply(&app, revision, change).await?;
    Ok(state.snapshot().await)
}
