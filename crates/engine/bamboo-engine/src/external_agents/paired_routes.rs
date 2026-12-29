//! Host-local pairing authority. A role can leave the native backend once.
//! Revoking it removes the transport grant, never the remote-only reservation.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use bamboo_config::{cluster_fabric::ClusterFabricConfig, Config, SchedulablePlacement};
use tokio::sync::RwLock;

use super::actor_adapter::ResolvedSchedulablePlacement;
use super::pool_decision::{display_label, PoolInventory};
use crate::runtime::execution::ExternalChildRunner;

pub(super) const POOL: &str = "swarm-paired";
const ROLES: [&str; 4] = ["swarm-01", "swarm-02", "swarm-03", "swarm-04"];

fn role_bit(role: &str) -> u8 {
    ROLES
        .iter()
        .position(|name| *name == role)
        .map_or(0, |index| 1 << index)
}

pub(super) struct PairedRoutes {
    /// This actor has no startup routes other than live pairing.
    pub(super) paired_only: bool,
    conflicts: u8,
    claimed: AtomicU8,
    activity: Arc<()>,
    pub(super) current: RwLock<Snapshot>,
}

#[derive(Clone)]
pub(super) struct PairedRun {
    pub(super) grant: Arc<ResolvedSchedulablePlacement>,
    /// Keeps the Host out of native-only mode until the final broker ACK.
    /// The checkpoint can retain this without retaining grant credentials.
    pub(super) activity: Arc<()>,
}

#[derive(Default)]
pub(super) struct Snapshot {
    pub(super) routes: HashMap<String, Arc<ResolvedSchedulablePlacement>>,
    inventory: ClusterFabricConfig,
}

impl Snapshot {
    pub(super) fn admits(&self, route: &Arc<ResolvedSchedulablePlacement>) -> bool {
        self.routes.values().any(|entry| Arc::ptr_eq(entry, route))
    }

    pub(super) fn inventory(&self, cluster: &str) -> PoolInventory {
        PoolInventory::from_fabric(&self.inventory, false, POOL, Some(cluster))
    }

    /// Called only after membership established a unique, trusted host.
    pub(super) fn label(&self, host: &str, mailbox: &str) -> Option<String> {
        let node = self.inventory.nodes.iter().find(|node| node.id == host)?;
        display_label(node, mailbox)
    }
}

impl PairedRoutes {
    pub(super) fn new(config: &Config, paired_only: bool) -> Self {
        let sub = config.subagents();
        let mut conflicts = 0;
        for role in super::config::parse_subagent_routing(config).keys() {
            conflicts |= role_bit(role);
        }
        for entry in &sub.remote_placements {
            conflicts |= role_bit(&entry.role);
        }
        for entry in &sub.schedulable_placements {
            conflicts |= if entry.pool == POOL {
                u8::MAX
            } else {
                role_bit(&entry.role)
            };
        }
        Self {
            paired_only,
            conflicts,
            claimed: AtomicU8::new(0),
            activity: Arc::new(()),
            current: Default::default(),
        }
    }

    pub(super) fn dormant(&self) -> bool {
        // Claiming a role is permanent, but the backend can become idle
        // again. New activity requires a published grant under this lock.
        self.paired_only
            && self.current.try_read().is_ok_and(|current| {
                current.routes.is_empty() && Arc::strong_count(&self.activity) == 1
            })
    }

    pub(super) async fn begin(&self, role: &str) -> Option<PairedRun> {
        let current = self.current.read().await;
        Some(PairedRun {
            grant: current.routes.get(role)?.clone(),
            activity: self.activity.clone(),
        })
    }

    /// Synchronous route selection cannot depend on a contended inventory
    /// lock. An in-flight refresh must never turn a remote role into Local.
    pub(super) fn owns(&self, role: &str) -> bool {
        let claimed = self.claimed.load(Ordering::Acquire);
        claimed != 0 && claimed & role_bit(role) != 0
    }

    pub(super) async fn replace(
        &self,
        routes: Vec<(SchedulablePlacement, String)>,
        inventory: ClusterFabricConfig,
        native: &dyn ExternalChildRunner,
    ) -> Result<(), String> {
        let mut mask = 0;
        let mut resolved: HashMap<String, Arc<ResolvedSchedulablePlacement>> = HashMap::new();
        for (route, token) in routes {
            let bit = role_bit(&route.role);
            if bit == 0 || route.pool != POOL || bit & (self.conflicts | mask) != 0 {
                return Err("Unknown or conflicting paired role or pool".into());
            }
            let placement = super::runtime::resolve_schedulable_placement(&route, Some(token));
            let parent = placement
                .broker_parent
                .as_ref()
                .ok_or("Invalid paired broker route")?;
            if !parent.cluster.as_deref().is_some_and(|name| {
                !name.is_empty() && name.trim() == name && !name.chars().any(char::is_control)
            }) {
                return Err("Paired routes require a named cluster".into());
            }
            if resolved.values().any(|other| {
                other.endpoint != placement.endpoint
                    || other.ca_cert_file != placement.ca_cert_file
                    || other.token == placement.token
                    || other.broker_parent.as_ref().is_none_or(|peer| {
                        peer.cluster != parent.cluster
                            || peer.parent_mailbox == parent.parent_mailbox
                    })
            }) {
                return Err("Paired routes require one broker and distinct parent grants".into());
            }
            mask |= bit;
            resolved.insert(route.role, Arc::new(placement));
        }

        let mut current = self.current.write().await;
        // Reopening a stopped pairing must also respect a planned update
        // that may now hold the native preparation permits.
        let activating = mask != 0 && current.routes.is_empty();
        let _hold = if activating || mask & !self.claimed.load(Ordering::Acquire) != 0 {
            Some(
                native
                    .try_hold_native_children_for_update()
                    .map_err(|_| "Native Child admission unavailable")?
                    .ok_or("Finish active native Children before binding new paired roles")?,
            )
        } else {
            None
        };
        // Membership refreshes keep an unchanged route valid. Revoking then
        // issuing an identical grant cannot revive a pending dispatch.
        for (role, next) in &mut resolved {
            if let Some(previous) = current.routes.get(role).filter(|old| **old == *next) {
                *next = previous.clone();
            }
        }
        *current = Snapshot {
            routes: resolved,
            inventory,
        };
        self.claimed.fetch_or(mask, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use bamboo_config::cluster_fabric::{Cluster, DeployProfile, Node, TrustLevel};
    use bamboo_domain::{PlacementBlocker, Session};

    use crate::external_agents::runtime::build_external_child_runner_with_live_config_and_codex_tokens;
    use crate::runtime::execution::SpawnJob;

    fn runner(config: &Config) -> Arc<dyn ExternalChildRunner> {
        build_external_child_runner_with_live_config_and_codex_tokens(
            config,
            Arc::new(RwLock::new(config.clone())),
            None,
            None,
            None,
            None,
        )
    }

    fn child(role: &str) -> Session {
        let mut session = Session::new_child("child", "root", "model", "Child");
        session
            .metadata
            .extend(crate::external_agents::resolve_runtime_metadata(
                &Config::default(),
                role,
            ));
        session.metadata.insert("subagent_type".into(), role.into());
        session
    }

    // A public test root only. No network, OS trust store or private key.
    fn cert() -> tempfile::NamedTempFile {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            "-----BEGIN CERTIFICATE-----
MIIBFjCBvgIJAJPldGvnrc0LMAoGCCqGSM49BAMCMBQxEjAQBgNVBAMMCWxvY2Fs
aG9zdDAeFw0yNjEyMjkxNDQ5MTJaFw0zNjEyMjYxNDQ5MTJaMBQxEjAQBgNVBAMM
CWxvY2FsaG9zdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABJLUA/nQSo/23DG9
z5DA+rWZVOi3tm8zvFC52ckg4SOa/D08IBqtEssmT/mJB80GbxSwO0S3eMfduItC
TWvoFPQwCgYIKoZIzj0EAwIDRwAwRAIgCDHQr/c3MPUbdRHvMjRY0ra69e+SpxuA
KGJ9IXFok70CIBp/zzJykZpphVir1Yjx/OoKRCHr4lV54ukVJSBC91DV
-----END CERTIFICATE-----
",
        )
        .unwrap();
        file
    }

    fn grant(cert: &tempfile::NamedTempFile, role: &str) -> (SchedulablePlacement, String) {
        (
            SchedulablePlacement {
                role: role.into(),
                pool: POOL.into(),
                registry_url: "wss://localhost:1".into(),
                token_env: None,
                ca_cert_file: Some(cert.path().display().to_string()),
                broker_parent: Some(bamboo_config::SchedulableBrokerParent {
                    parent_mailbox: format!("parent-{role}"),
                    parent_role: "parent".into(),
                    cluster: Some("paired".into()),
                }),
                placement_requirements: Some(bamboo_config::OperatorPlacementRequirements {
                    trust_zone: "trusted".into(),
                    ..Default::default()
                }),
            },
            format!("synthetic-transport-authority-{role}"),
        )
    }

    #[tokio::test]
    async fn fresh_host_claims_only_approved_roles_and_revocation_never_falls_back() {
        let config = Config::default();
        let host = runner(&config);
        let other = runner(&config);
        let cert = cert();
        let mut session = child(ROLES[0]);
        assert!(host.supports_native_ticket_budget());
        assert!(host.supports_native_child_startup(&session));
        let hold = host.try_hold_native_children_for_update().unwrap().unwrap();
        let grants = ROLES.map(|role| grant(&cert, role)).to_vec();
        assert!(host
            .set_paired_routes(grants.clone(), Default::default())
            .await
            .is_err());
        assert!(host.pool_bindings().unwrap().is_empty());
        drop(hold);
        host.set_paired_routes(grants, Default::default())
            .await
            .unwrap();
        assert!(!host.supports_native_ticket_budget());
        assert!(host
            .try_hold_native_children_for_update()
            .unwrap()
            .is_none());
        assert!(!host.supports_native_child_startup(&session));
        assert!(host.should_handle(&session).await);
        assert!(host.supports_native_child_startup(&child("swarm-05")));
        assert!(host.supports_native_child_startup(&child("worker")));
        assert!(other.supports_native_child_startup(&session));
        assert_eq!(host.pool_bindings().unwrap().len(), ROLES.len());
        host.set_paired_routes(vec![], Default::default())
            .await
            .unwrap();
        assert!(host.pool_bindings().unwrap().is_empty());
        assert!(host.supports_native_ticket_budget());
        assert!(host.supports_native_child_startup(&child("worker")));
        assert!(!host.supports_native_child_startup(&session));
        let job = SpawnJob {
            parent_session_id: "root".into(),
            child_session_id: "child".into(),
            model: "model".into(),
            disabled_tools: None,
        };
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let error = host
            .execute_external_child(&mut session, &job, tx, Default::default())
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("remote_broker_activation_unavailable"));
        let decision = host.last_pool_decision().unwrap();
        assert!(!decision.dispatched);
        assert!(decision
            .blockers
            .contains(&PlacementBlocker::RouteUnavailable));
        assert_eq!(session.metadata["requested_pool"], POOL);
    }

    #[tokio::test]
    async fn stopped_pairing_restores_native_updates_and_respects_the_hold_on_reopening() {
        let host = runner(&Config::default());
        let (_cert, grant, inventory) = fixture();
        let grants = vec![grant];
        host.set_paired_routes(grants.clone(), inventory.clone())
            .await
            .unwrap();
        host.set_paired_routes(vec![], Default::default())
            .await
            .unwrap();
        let update = host.try_hold_native_children_for_update().unwrap().unwrap();
        assert!(host
            .set_paired_routes(grants.clone(), inventory.clone())
            .await
            .is_err());
        assert!(host.supports_native_ticket_budget());
        assert!(host.pool_bindings().unwrap().is_empty());
        assert!(!host.supports_native_child_startup(&child(ROLES[0])));
        drop(update);
        host.set_paired_routes(grants, inventory).await.unwrap();
        assert!(!host.supports_native_ticket_budget());
        host.set_paired_routes(vec![], Default::default())
            .await
            .unwrap();
        assert!(host.supports_native_ticket_budget());
        assert!(!host.supports_native_child_startup(&child(ROLES[0])));
    }

    #[tokio::test]
    async fn invalid_refresh_preserves_pinned_scheduled_and_paired_routes() {
        let mut config = Config::default();
        config
            .subagents_mut()
            .remote_placements
            .push(bamboo_config::RemoteActorPlacement {
                role: ROLES[0].into(),
                ..Default::default()
            });
        config
            .subagents_mut()
            .schedulable_placements
            .push(SchedulablePlacement {
                role: ROLES[1].into(),
                pool: "ordinary".into(),
                ..Default::default()
            });
        config.extra.insert(
            "subagentRouting".into(),
            serde_json::json!({"swarm-03":{"runtime":"external","agent_id":"expert"}}),
        );
        let host = runner(&config);
        let cert = cert();
        let valid = grant(&cert, ROLES[3]);
        host.set_paired_routes(vec![valid.clone()], Default::default())
            .await
            .unwrap();
        let bindings = host.pool_bindings().unwrap();
        assert_eq!(bindings.len(), 2);
        assert_eq!(bindings[ROLES[1]], "ordinary");
        assert_eq!(bindings[ROLES[3]], POOL);
        let mut unnamed = valid.clone();
        unnamed.0.broker_parent.as_mut().unwrap().cluster = None;
        let mut untrusted = valid.clone();
        untrusted.0.registry_url = "ws://localhost:1".into();
        for invalid in [
            vec![unnamed],
            vec![untrusted],
            vec![valid.clone(), valid.clone()],
            vec![(valid.0.clone(), "short".into())],
            vec![grant(&cert, "worker")],
            vec![grant(&cert, ROLES[0])],
            vec![grant(&cert, ROLES[1])],
            vec![grant(&cert, ROLES[2])],
        ] {
            let error = host
                .set_paired_routes(invalid, Default::default())
                .await
                .unwrap_err();
            assert!(!error.contains(&valid.1));
            assert_eq!(host.pool_bindings().unwrap(), bindings);
        }
        assert!(!host.supports_native_child_startup(&child(ROLES[0])));
        assert!(host.supports_native_child_startup(&child("worker")));
        host.set_paired_routes(vec![], Default::default())
            .await
            .unwrap();
        assert!(
            !host.supports_native_ticket_budget(),
            "the configured P2 route is still present"
        );
        assert!(host.try_hold_native_children_for_update().is_err());
    }

    pub(in crate::external_agents) fn fixture() -> (
        tempfile::NamedTempFile,
        (SchedulablePlacement, String),
        ClusterFabricConfig,
    ) {
        let cert = cert();
        let grant = grant(&cert, ROLES[0]);
        let mut fabric = ClusterFabricConfig::default();
        fabric.clusters.push(Cluster {
            name: "paired".into(),
            node_ids: vec!["worker-host".into()],
            ..Default::default()
        });
        fabric.nodes.push(Node {
            id: "worker-host".into(),
            label: "Mac mini".into(),
            placement: Default::default(),
            trust_level: TrustLevel::Trusted,
            state: None,
            enabled: true,
            deploy: DeployProfile {
                default_role: Some(POOL.into()),
                ..Default::default()
            },
        });
        (cert, grant, fabric)
    }

    #[tokio::test]
    async fn membership_refresh_rechecks_trust_and_reissue_cannot_revive_old_grant() {
        let config = Config::default();
        let native =
            crate::external_agents::local_task::LocalTaskChildRunner::new(&config, None, None);
        let routes = PairedRoutes::new(&config, true);
        let (_cert, grant, mut fabric) = fixture();
        routes
            .replace(vec![grant.clone()], fabric.clone(), &native)
            .await
            .unwrap();
        let bound = {
            let admission = routes.current.read().await;
            assert_eq!(
                admission
                    .inventory("paired")
                    .blocker("worker-host", "mailbox"),
                None
            );
            assert_eq!(
                admission.inventory("paired").blocker("another", "mailbox"),
                Some(PlacementBlocker::ClusterMembership)
            );
            assert_eq!(
                admission.label("worker-host", "mailbox").as_deref(),
                Some("Mac mini")
            );
            assert!(!format!("{:?}", admission.routes).contains(&grant.1));
            admission.routes[ROLES[0]].clone()
        };
        fabric.nodes[0].trust_level = TrustLevel::Untrusted;
        routes
            .replace(vec![grant.clone()], fabric, &native)
            .await
            .unwrap();
        {
            let admission = routes.current.read().await;
            assert!(admission.admits(&bound));
            assert_eq!(
                admission
                    .inventory("paired")
                    .blocker("worker-host", "mailbox"),
                Some(PlacementBlocker::Trust)
            );
        }
        routes
            .replace(vec![], Default::default(), &native)
            .await
            .unwrap();
        routes
            .replace(vec![grant], Default::default(), &native)
            .await
            .unwrap();
        let admission = routes.current.read().await;
        assert!(!admission.admits(&bound));
        assert_eq!(
            admission
                .inventory("paired")
                .blocker("worker-host", "mailbox"),
            Some(PlacementBlocker::ClusterMembership)
        );
    }
}
