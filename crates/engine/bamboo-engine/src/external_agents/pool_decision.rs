//! Last operator-visible decision in this Host. No worker-provided strings,
//! routing identities, Run payloads or credentials are retained.
use bamboo_domain::{HostPlacementRequest, PlacementBlocker, RegisteredWorkerHost};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::{collections::BTreeSet, sync::Mutex};

pub(crate) const MAX_BINDINGS: usize = 32;

#[derive(Clone, Debug, Serialize)]
pub struct PoolDecision {
    pub observed_at: DateTime<Utc>,
    pub role: String,
    pub pool: String,
    pub candidates: usize,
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
            paused: Default::default(),
            decision: PoolDecision {
                observed_at: Utc::now(),
                role: role.to_owned(),
                pool: pool.to_owned(),
                candidates: 0,
                eligible: 0,
                blockers: BTreeSet::new(),
                missing_tools: BTreeSet::new(),
                dispatched: false,
                worker_label: None,
            },
        }
    }
}

/// Negative filter only. A node ID matches the authenticated host identity
/// for its pool. A deployment mailbox is meaningful only on its own broker.
#[derive(Default)]
pub(crate) struct PausedWorkers {
    hosts: BTreeSet<String>,
    mailboxes: BTreeSet<String>,
}

impl PausedWorkers {
    pub(crate) fn from_config(config: &bamboo_config::Config, endpoint: &str, pool: &str) -> Self {
        let mut result = Self::default();
        let same_broker = config
            .subagents()
            .broker
            .as_ref()
            .is_some_and(|b| b.endpoint == endpoint);
        for node in config.cluster_fabric.nodes.iter().filter(|n| !n.enabled) {
            if node.deploy.worker_role() == pool {
                result.hosts.insert(node.id.clone());
            }
            if same_broker {
                if let Some(mailbox) = node.state.as_ref().and_then(|s| s.worker_id.as_ref()) {
                    result.mailboxes.insert(mailbox.clone());
                }
            }
        }
        result
    }

    pub(crate) fn contains(&self, host: &str, mailbox: &str) -> bool {
        self.hosts.contains(host) || self.mailboxes.contains(mailbox)
    }
}

pub(crate) struct Attempt<'a> {
    pub(crate) paused: PausedWorkers,
    target: &'a Decisions,
    decision: PoolDecision,
}

impl Attempt<'_> {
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
        if self.paused.contains(&host.host_ref, &host.mailbox) {
            self.reject(PlacementBlocker::Paused);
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
    let label = node.label.trim();
    (matches.next().is_none()
        && node.enabled
        && node
            .state
            .as_ref()
            .is_some_and(|s| s.status == bamboo_config::cluster_fabric::NodeStatus::Running)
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
    fn paused_external_node_without_a_role_uses_the_resident_default() {
        let mut config = bamboo_config::Config::default();
        let mut external = node("book", "unused");
        external.enabled = false;
        external.state = None;
        external.deploy.default_role = None;
        config.cluster_fabric.nodes.push(external);
        let paused = |pool| PausedWorkers::from_config(&config, "wss://broker", pool);
        assert!(paused("general-purpose").contains("book", "external-worker"));
        assert!(!paused("worker").contains("book", "external-worker"));
        assert!(!paused("general-purpose").contains("unrelated", "external-worker"));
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
