//! A Host session owns one isolated scoped Broker. No SSH nodes, persistent
//! provider settings or other listeners are touched by pairing.
use super::{error, Admission, Grant, Hello, Task};
use crate::{app_state::AppState, error::AppError};
use bamboo_broker::{BrokerCore, BrokerLimits, BrokerServer, PairedWorkers, PeerPolicy};
use bamboo_config::cluster_fabric::{
    Cluster, ClusterFabricConfig, DeployProfile, Node, NodePlacement, TrustLevel,
};
use bamboo_config::{OperatorPlacementRequirements, SchedulableBrokerParent, SchedulablePlacement};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::Instant};
use uuid::Uuid;

pub(super) const POOL: &str = "swarm-paired";
const PARENTS: usize = 4;
// A scoped broker peer has at most 16 destinations. Never recycle a
// destination while its previous mailbox might have durable frames.
const MAX_WORKERS: usize = 16;
const LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);

fn secret() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

struct Member {
    id: String,
    mailbox: String,
    hello: Hello,
}

pub(super) struct Host {
    pub address: Ipv4Addr,
    pub cluster: String,
    members: Vec<Member>,
    next: usize,
    expires: DateTime<Utc>,
    port: u16,
    pem: String,
    mailbox_prefix: String,
    routes: Vec<(SchedulablePlacement, String)>,
    authority: PairedWorkers,
    core: Arc<BrokerCore>,
    server: Task,
    _files: tempfile::TempDir,
}

impl Host {
    pub fn stopped(&self) -> bool {
        self.server.0.is_finished() || self.expires <= Utc::now()
    }

    pub fn full(&self) -> bool {
        self.next >= MAX_WORKERS
    }

    pub async fn new(
        address: Ipv4Addr,
        cluster: String,
        owner: std::sync::Weak<AppState>,
    ) -> Result<Self, AppError> {
        let files = tempfile::Builder::new()
            .prefix("bamboo-paired-")
            .tempdir()
            .map_err(|_| error("Pairing storage unavailable"))?;
        let cert_path = files.path().join("broker.pem");
        let key_path = files.path().join("broker.key");
        let tls = rcgen::generate_simple_self_signed(vec![address.to_string()])
            .map_err(|_| error("Could not create broker identity"))?;
        let pem = tls.cert.pem();
        std::fs::write(&cert_path, &pem)
            .map_err(|_| error("Could not store broker certificate"))?;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        use std::io::Write;
        opts.open(&key_path)
            .and_then(|mut f| f.write_all(tls.signing_key.serialize_pem().as_bytes()))
            .map_err(|_| error("Could not prepare broker identity"))?;
        let listener = TcpListener::bind((address, 0))
            .await
            .map_err(|_| error("Could not bind selected LAN address"))?;
        let port = listener
            .local_addr()
            .map_err(|_| error("Broker address unavailable"))?
            .port();
        let expires = Utc::now() + LIFETIME;
        let session = Uuid::new_v4().simple().to_string();
        let mailbox_prefix = format!("paired-{session}-");
        let targets: Vec<_> = (0..MAX_WORKERS)
            .map(|i| format!("{mailbox_prefix}{i}"))
            .collect();
        let destinations: Vec<_> = targets
            .iter()
            .map(|to| json!({"mailbox":to,"kinds":["fenced_run","steer","approval_reply"]}))
            .collect();
        let mut peers = Vec::new();
        let mut routes = Vec::new();
        for index in 1..=PARENTS {
            let mailbox = format!("parent-{session}-{index}");
            let token = secret();
            peers.push(json!({"credential":token,"host":mailbox,"role":"host","mailbox":mailbox,"expires_at":expires,
                            "presence":[POOL],"cancel":targets,"destinations":destinations}));
            routes.push((
                SchedulablePlacement {
                    role: format!("swarm-{index:02}"),
                    pool: POOL.into(),
                    registry_url: format!("wss://{address}:{port}"),
                    ca_cert_file: Some(cert_path.to_string_lossy().into_owned()),
                    token_env: None,
                    broker_parent: Some(SchedulableBrokerParent {
                        parent_mailbox: mailbox,
                        parent_role: "host".into(),
                        cluster: Some(cluster.clone()),
                    }),
                    placement_requirements: Some(OperatorPlacementRequirements {
                        trust_zone: "paired".into(),
                        workspace_label: Some("dedicated".into()),
                        network_zone: Some("private".into()),
                        ..Default::default()
                    }),
                },
                token,
            ));
        }
        let (policy, authority) =
            PeerPolicy::with_pairing(json!({"peers":peers}).to_string().as_bytes())
                .map_err(|_| error("Invalid paired broker policy"))?;
        let core = Arc::new(BrokerCore::new_scoped(files.path().join("inbox")));
        let server = BrokerServer::with_peer_policy(core.clone(), policy, BrokerLimits::default())
            .with_tls(&cert_path, &key_path)
            .map_err(|_| error("Could not start scoped TLS broker"))?;
        std::fs::remove_file(key_path).map_err(|_| error("Could not retire broker key file"))?;
        let identity = mailbox_prefix.clone();
        let server = Task(tokio::spawn(async move {
            let _ = tokio::time::timeout_at(
                Instant::now() + LIFETIME,
                Arc::new(server).serve(listener),
            )
            .await;
            // Do not depend on an open settings tab to release the broker
            // grants. A retiring listener cannot clear a replacement session.
            if let Some(app) = owner.upgrade() {
                let mut state = app.pairing.state.lock().await;
                if state
                    .host
                    .as_ref()
                    .is_some_and(|h| h.mailbox_prefix == identity)
                {
                    state.revision = Uuid::new_v4();
                    let _ = state.stop(&app).await;
                }
            }
        }));
        Ok(Self {
            address,
            cluster,
            members: Vec::new(),
            next: 0,
            expires,
            port,
            pem,
            mailbox_prefix,
            routes,
            authority,
            core,
            server,
            _files: files,
        })
    }

    pub async fn publish(&self, app: &AppState) -> Result<(), AppError> {
        if self.members.is_empty() {
            return app
                .external_child_runner
                .set_paired_routes(Vec::new(), Default::default())
                .await
                .map_err(|_| error("Could not clear paired routes"));
        }
        let mut inventory = ClusterFabricConfig::default();
        let mut group = Cluster {
            name: self.cluster.clone(),
            description: None,
            node_ids: Vec::new(),
        };
        for member in &self.members {
            group.node_ids.push(member.id.clone());
            inventory.nodes.push(Node {
                id: member.id.clone(),
                label: member.hello.label.clone(),
                enabled: true,
                placement: NodePlacement::Local,
                trust_level: TrustLevel::Trusted,
                state: None,
                deploy: DeployProfile {
                    default_role: Some(POOL.into()),
                    ..Default::default()
                },
            });
        }
        inventory.clusters.push(group);
        app.external_child_runner
            .set_paired_routes(self.routes.clone(), inventory)
            .await
            .map_err(|_| error("Paired routes unavailable or conflict with configured roles"))
    }

    pub async fn status(&self) -> Value {
        let online = self.core.connected_by_role(POOL).await;
        let members:Vec<_>=self.members.iter().map(|m|json!({
            "id":m.id,"label":m.hello.label,"mode":m.hello.mode,"online":online.contains(&m.mailbox)
        })).collect();
        json!({"cluster":self.cluster,"address":self.address,"members":members,"expires_at":self.expires,
               "roles":self.routes.iter().map(|(p,_)|&p.role).collect::<Vec<_>>()})
    }

    pub async fn revoke(&mut self, app: &AppState, id: &str) -> Result<(), AppError> {
        let i = self
            .members
            .iter()
            .position(|m| m.id == id)
            .ok_or(AppError::ConfigFieldConflict)?;
        self.authority.revoke(id);
        self.members.remove(i);
        self.publish(app).await
    }

    pub async fn approve(&mut self, app: &AppState, request: Admission) -> Result<(), AppError> {
        if self.full() || self.stopped() {
            return Err(error("Start a new pairing session"));
        }
        if self
            .members
            .iter()
            .any(|m| m.hello.label == request.hello.label)
        {
            return Err(error("Use a unique worker label"));
        }
        let (reply, connection) = tokio::sync::oneshot::channel();
        request
            .claim
            .send(reply)
            .map_err(|_| error("Joining device disconnected"))?;
        let mut channel = connection
            .await
            .map_err(|_| error("Joining device disconnected"))?;
        let id = request.id;
        let mailbox = format!("{}{}", self.mailbox_prefix, self.next);
        let token = secret();
        let destinations:Vec<_>=self.routes.iter().filter_map(|(p,_)|p.broker_parent.as_ref())
            .map(|p|json!({"mailbox":p.parent_mailbox,"kinds":["event","outcome","session_message_admitted","approval_request"]})).collect();
        let peer = json!({"credential":token,"mailbox":mailbox,"role":POOL,"host":id,"expires_at":self.expires,"max_slots":1,
            "destinations":destinations,"host_capabilities":{"placement_class":"remote","project_ids":[],"allow_unscoped_project":true,
            "trust_zone":"paired","workspace_labels":["dedicated"],"executors":["bamboo-runtime"],"tools":["exec_command","write_stdin"],
            "network_zones":["private"],"network_isolation":false,"allowed_permission_modes":[request.hello.mode]}});
        self.authority
            .register(json!({"peers":[peer]}).to_string().as_bytes())
            .map_err(|_| error("Invalid worker grant"))?;
        self.next += 1;
        let grant = Grant {
            mode: request.hello.mode,
            mailbox: mailbox.clone(),
            cluster: self.cluster.clone(),
            certificate: self.pem.clone(),
            port: self.port,
            token,
        };
        self.members.push(Member {
            id: id.clone(),
            mailbox,
            hello: request.hello,
        });
        let result = async {
            self.publish(app).await?;
            channel
                .send(&grant)
                .await
                .map_err(|_| error("Joining device disconnected"))?;
            if !matches!(
                tokio::time::timeout(Duration::from_secs(5), channel.receive::<bool>()).await,
                Ok(Ok(true))
            ) {
                return Err(error("Joining device did not acknowledge grant"));
            }
            Ok(())
        }
        .await;
        if result.is_err() {
            let _ = self.revoke(app, &id).await;
        }
        result
    }
}
