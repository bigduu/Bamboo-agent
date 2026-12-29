//! Last operator-visible decision in this Host. No worker-provided strings,
//! routing identities, Run payloads or credentials are retained.
use bamboo_config::cluster_fabric::{ClusterFabricConfig, TrustLevel};
use bamboo_domain::{HostPlacementRequest, PlacementBlocker, RegisteredWorkerHost};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

pub(crate) const MAX_BINDINGS: usize = 32;

#[derive(Clone, Debug, Serialize)]
pub struct PoolDecision {
    pub observed_at: DateTime<Utc>,
    pub role: String,
    pub pool: String,
    pub candidates: usize,
    /// Enabled, trusted inventory records for the route, independent of
    /// online presence or authorization to send a particular Run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_members: Option<usize>,
    pub eligible: usize,
    pub blockers: BTreeSet<PlacementBlocker>,
    pub missing_tools: BTreeSet<String>,
    pub dispatched: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_label: Option<String>,
}

#[derive(Default)]
pub(crate) struct Decisions(Mutex<Option<PoolDecision>>);

impl Decisions {
    pub(crate) fn last(&self) -> Option<PoolDecision> {
        self.0.lock().ok()?.clone()
    }

    pub(crate) fn begin(&self, role: &str, pool: &str) -> Attempt<'_> {
        Attempt {
            target: self,
            inventory: Default::default(),
            decision: PoolDecision {
                observed_at: Utc::now(),
                role: role.to_owned(),
                pool: pool.to_owned(),
                candidates: 0,
                cluster_members: None,
                eligible: 0,
                blockers: BTreeSet::new(),
                missing_tools: BTreeSet::new(),
                dispatched: false,
                worker_label: None,
            },
        }
    }
}

/// A named cluster can only narrow the independently authorized broker set.
/// Without a binding, retain the original negative-only pause policy.
#[derive(Default)]
pub(crate) struct PoolInventory {
    paused_hosts: BTreeSet<String>,
    paused_mailboxes: BTreeSet<String>,
    members: Option<BTreeMap<String, TrustLevel>>,
}

impl PoolInventory {
    pub(crate) fn from_config(
        config: &bamboo_config::Config,
        endpoint: &str,
        pool: &str,
        cluster: Option<&str>,
    ) -> Self {
        let same_broker = config
            .subagents()
            .broker
            .as_ref()
            .is_some_and(|b| b.endpoint == endpoint);
        Self::from_fabric(&config.cluster_fabric, same_broker, pool, cluster)
    }

    pub(super) fn from_fabric(
        fabric: &ClusterFabricConfig,
        same_broker: bool,
        pool: &str,
        cluster: Option<&str>,
    ) -> Self {
        let mut result = Self {
            members: cluster.map(|name| Self::members(fabric, name, pool)),
            ..Default::default()
        };
        for node in fabric.nodes.iter().filter(|n| !n.enabled) {
            if node.deploy.worker_role() == pool {
                result.paused_hosts.insert(node.id.clone());
            }
            if same_broker {
                if let Some(mailbox) = node.state.as_ref().and_then(|s| s.worker_id.as_ref()) {
                    result.paused_mailboxes.insert(mailbox.clone());
                }
            }
        }
        result
    }

    fn members(
        fabric: &ClusterFabricConfig,
        name: &str,
        pool: &str,
    ) -> BTreeMap<String, TrustLevel> {
        let mut groups = fabric.clusters.iter().filter(|group| group.name == name);
        let Some(group) = groups.next() else {
            return BTreeMap::new();
        };
        if name.trim().is_empty() || groups.next().is_some() {
            return BTreeMap::new();
        }
        // Resolve by the full authenticated WorkerHost identity only. Neither
        // a display label, a mailbox nor the presence of a role is a binding.
        let ids: BTreeSet<_> = group.node_ids.iter().collect();
        let mut seen = BTreeSet::new();
        let mut members = BTreeMap::new();
        for node in fabric.nodes.iter().filter(|node| ids.contains(&node.id)) {
            if !seen.insert(&node.id) {
                // Multiple inventory records for one identity are ambiguous,
                // even when just one of them advertises the selected pool.
                members.remove(&node.id);
            } else if node.enabled && node.deploy.worker_role() == pool {
                members.insert(node.id.clone(), node.trust_level);
            }
        }
        members
    }

    pub(super) fn empty_cluster(&self) -> bool {
        self.members.as_ref().is_some_and(BTreeMap::is_empty)
    }

    pub(crate) fn blocker(&self, host: &str, mailbox: &str) -> Option<PlacementBlocker> {
        if self.paused_hosts.contains(host) || self.paused_mailboxes.contains(mailbox) {
            return Some(PlacementBlocker::Paused);
        }
        match self.members.as_ref()?.get(host) {
            Some(TrustLevel::Trusted) => None,
            Some(TrustLevel::Untrusted) => Some(PlacementBlocker::Trust),
            None => Some(PlacementBlocker::ClusterMembership),
        }
    }
}

pub(crate) struct Attempt<'a> {
    inventory: PoolInventory,
    target: &'a Decisions,
    decision: PoolDecision,
}

impl Attempt<'_> {
    pub(crate) fn set_inventory(&mut self, inventory: PoolInventory) {
        self.decision.cluster_members = inventory.members.as_ref().map(|members| {
            members
                .values()
                .filter(|level| **level == TrustLevel::Trusted)
                .count()
        });
        self.inventory = inventory;
    }

    pub(crate) fn candidates(&mut self, count: usize) {
        self.decision.candidates = count;
        self.decision.eligible = 0;
        self.decision.blockers.clear();
        self.decision.missing_tools.clear();
    }

    pub(crate) fn transient(&self) -> bool {
        use PlacementBlocker::{AtCapacity, NoMatchingRole, RouteUnavailable};
        self.decision
            .blockers
            .iter()
            .any(|reason| matches!(reason, AtCapacity | NoMatchingRole | RouteUnavailable))
    }

    pub(crate) fn reject(&mut self, reason: PlacementBlocker) {
        self.decision.blockers.insert(reason);
    }

    pub(crate) fn eligible(
        &mut self,
        request: &HostPlacementRequest,
        host: &RegisteredWorkerHost,
    ) -> bool {
        if let Some(reason) = self.inventory.blocker(&host.host_ref, &host.mailbox) {
            self.reject(reason);
            return false;
        }
        if host.capabilities.placement_class != bamboo_domain::ActorPlacementClass::Remote {
            self.reject(PlacementBlocker::Environment);
            return false;
        }
        if let Some(reason) = request.blocker(host) {
            self.reject(reason);
            if reason == PlacementBlocker::MissingTools {
                let missing = request.required_tools.difference(&host.capabilities.tools);
                for tool in missing {
                    if self.decision.missing_tools.len() >= 16 {
                        break;
                    }
                    // Only identifiers from the local request can be disclosed.
                    if super::runtime::valid_placement_identifier(tool) {
                        self.decision.missing_tools.insert(tool.clone());
                    }
                }
            }
            return false;
        }
        self.decision.eligible += 1;
        true
    }

    pub(crate) fn dispatched(
        mut self,
        session: &mut bamboo_domain::Session,
        label: Option<String>,
    ) {
        let display = label.as_ref().unwrap_or(&self.decision.pool);
        session.metadata.insert(
            "placement".into(),
            serde_json::json!({"kind":"remote","host":display}).to_string(),
        );
        self.decision.dispatched = true;
        self.decision.worker_label = label;
    }
}

// Covers early exits, including a lost route between selection and the
// delivery receipt. No attempt to retry a possibly committed delivery.
impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let d = &mut self.decision;
        if !super::runtime::valid_placement_identifier(&d.role)
            || !super::runtime::valid_placement_identifier(&d.pool)
        {
            return;
        }
        if !d.dispatched && (d.eligible > 0 || d.blockers.is_empty()) {
            d.blockers.insert(PlacementBlocker::RouteUnavailable);
        }
        d.observed_at = Utc::now();
        if let Ok(mut last) = self.target.0.lock() {
            *last = Some(d.clone());
        }
    }
}

pub(crate) fn requested(session: &mut bamboo_domain::Session, pool: &str) {
    // An absent placement would project as local. A pending/failed selection
    // has no confirmed execution host, even after a successful earlier Run.
    session.metadata.insert(
        "placement".into(),
        serde_json::json!({"kind":"unassigned","host":""}).to_string(),
    );
    session.metadata.remove("requested_pool");
    if super::runtime::valid_placement_identifier(pool) {
        session
            .metadata
            .insert("requested_pool".into(), pool.to_owned());
    }
}

pub(crate) fn worker_label(
    nodes: &[bamboo_config::cluster_fabric::Node],
    mailbox: &str,
) -> Option<String> {
    let mut matches = nodes
        .iter()
        .filter(|node| node.state.as_ref().and_then(|s| s.worker_id.as_deref()) == Some(mailbox));
    let node = matches.next()?;
    if matches.next().is_some()
        || !node
            .state
            .as_ref()
            .is_some_and(|s| s.status == bamboo_config::cluster_fabric::NodeStatus::Running)
    {
        return None;
    }
    display_label(node, mailbox)
}

pub(super) fn display_label(
    node: &bamboo_config::cluster_fabric::Node,
    mailbox: &str,
) -> Option<String> {
    let label = node.label.trim();
    (node.enabled
        && !label.is_empty()
        && label.len() <= 80
        && label != mailbox
        && label
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | ' ')))
    .then(|| label.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_config::cluster_fabric::{Node, NodeState, NodeStatus};
    use bamboo_domain::{Session, Storage};

    fn node(label: &str, id: &str) -> Node {
        Node {
            id: label.into(),
            label: label.into(),
            placement: Default::default(),
            trust_level: Default::default(),
            deploy: bamboo_config::cluster_fabric::DeployProfile {
                default_role: Some("worker".into()),
                ..Default::default()
            },
            state: Some(NodeState {
                worker_id: Some(id.into()),
                status: NodeStatus::Running,
                ..Default::default()
            }),
            enabled: true,
        }
    }

    #[test]
    fn cluster_membership_uses_current_ids_and_never_a_label_or_mailbox() {
        use bamboo_config::cluster_fabric::Cluster;
        use PlacementBlocker::*;

        let mut config = bamboo_config::Config::default();
        let mut external = node("book", "mini");
        external.id = "node-1".into();
        external.state = None;
        let mut untrusted = node("node-2", "untrusted");
        untrusted.trust_level = TrustLevel::Untrusted;
        let mut different = node("node-3", "wrong-pool");
        different.deploy.default_role = Some("private".into());
        let mut outside = node("node-4", "node-1");
        outside.label = "node-1".into();
        config.cluster_fabric.nodes = vec![external.clone(), untrusted, different, outside];
        let group = Cluster {
            name: "macs".into(),
            node_ids: vec![
                "node-1".into(),
                "node-2".into(),
                "node-3".into(),
                "missing".into(),
            ],
            ..Default::default()
        };
        fn inventory(config: &bamboo_config::Config) -> PoolInventory {
            PoolInventory::from_config(config, "wss://broker", "worker", Some("macs"))
        }
        assert_eq!(
            inventory(&config).blocker("node-1", "mini"),
            Some(ClusterMembership)
        );
        config.cluster_fabric.clusters.push(group.clone());
        let eligible = inventory(&config);
        assert_eq!(eligible.blocker("node-1", "mini"), None);
        assert_eq!(eligible.blocker("node-2", "unused"), Some(Trust));
        for outside in ["node-3", "node-4", "book", "missing"] {
            assert_eq!(eligible.blocker(outside, "node-1"), Some(ClusterMembership));
        }
        let decisions = Decisions::default();
        let mut attempt = decisions.begin("reviewer", "worker");
        attempt.set_inventory(eligible);
        drop(attempt);
        let snapshot = serde_json::to_value(decisions.last().unwrap()).unwrap();
        assert_eq!(snapshot["cluster_members"], 1);
        assert!(!snapshot.to_string().contains("node-"));

        config.cluster_fabric.nodes[0].enabled = false;
        assert_eq!(inventory(&config).blocker("node-1", "mini"), Some(Paused));
        config.cluster_fabric.nodes[0].enabled = true;
        config.cluster_fabric.nodes.push(external);
        assert_eq!(
            inventory(&config).blocker("node-1", "mini"),
            Some(ClusterMembership)
        );
        config.cluster_fabric.nodes.pop();
        config.cluster_fabric.clusters.push(group);
        assert_eq!(
            inventory(&config).blocker("node-1", "mini"),
            Some(ClusterMembership)
        );
        config.cluster_fabric.clusters.pop();
        config.cluster_fabric.clusters[0].node_ids.clear();
        assert_eq!(
            inventory(&config).blocker("node-1", "mini"),
            Some(ClusterMembership)
        );
        let legacy = PoolInventory::from_config(&config, "wss://broker", "worker", None);
        assert_eq!(legacy.blocker("node-4", "unused"), None);
    }

    #[test]
    fn paused_external_node_without_a_role_uses_the_resident_default() {
        let mut config = bamboo_config::Config::default();
        let mut external = node("book", "unused");
        external.enabled = false;
        external.state = None;
        external.deploy.default_role = None;
        config.cluster_fabric.nodes.push(external);
        let paused = |pool| PoolInventory::from_config(&config, "wss://broker", pool, None);
        assert_eq!(
            paused("general-purpose").blocker("book", "external-worker"),
            Some(PlacementBlocker::Paused)
        );
        assert_eq!(paused("worker").blocker("book", "external-worker"), None);
        assert_eq!(
            paused("general-purpose").blocker("unrelated", "external-worker"),
            None
        );
    }

    #[tokio::test]
    async fn scheduled_child_index_follows_confirmed_worker_across_activations() {
        let home = tempfile::tempdir().unwrap();
        let store = bamboo_storage::SessionStoreV2::new(home.path().into())
            .await
            .unwrap();
        let root = Session::new("parent", "model");
        store.save_session(&root).await.unwrap();
        let mut child = Session::new_child_of("child", &root, "model", "child");
        let decisions = Decisions::default();
        let mut nodes = [node("Machine A", "box-a"), node("Machine B", "box-b")];
        nodes[0].state.as_mut().unwrap().status = NodeStatus::NotDeployed;
        for (mailbox, kind, display) in [
            (Some("box-b"), "remote", "Machine B"),
            (None, "unassigned", ""),
            (Some("box-a"), "remote", "Machine A"),
            (Some("unmapped"), "remote", "worker"),
        ] {
            requested(&mut child, "worker");
            let attempt = decisions.begin("reviewer", "worker");
            if let Some(id) = mailbox {
                attempt.dispatched(&mut child, worker_label(&nodes, id));
            } else {
                drop(attempt);
            }
            store.save_session(&child).await.unwrap();
            child = store.load_session(&child.id).await.unwrap().unwrap();
            let indexed = store
                .get_index_entry(&child.id)
                .await
                .unwrap()
                .placement
                .unwrap();
            assert_eq!(indexed.kind, kind);
            assert_eq!(indexed.host, display);
            assert_eq!(
                serde_json::to_value(indexed).unwrap(),
                serde_json::from_str::<serde_json::Value>(&child.metadata["placement"]).unwrap()
            );
            assert_eq!(child.metadata["requested_pool"], "worker");
            assert_eq!(decisions.last().unwrap().dispatched, mailbox.is_some());
            nodes[0].state.as_mut().unwrap().status = NodeStatus::Running;
        }
        assert!(worker_label(&[node("A", "same"), node("B", "same")], "same").is_none());
        assert!(worker_label(&[node("wss://example.invalid", "target")], "target").is_none());
    }
}
