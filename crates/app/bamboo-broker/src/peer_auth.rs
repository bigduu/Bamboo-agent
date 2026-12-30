//! Explicit startup policy for the opt-in scoped broker listener.
use bamboo_domain::{WorkerHostCapabilities, MAX_WORKER_HOST_SLOTS};
use bamboo_subagent::{ActorEventBatch, ActorEventQos, AgentRef, InboxKind};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use std::{
    collections::HashSet,
    sync::{Arc, RwLock},
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::core::{is_unfenced_execution, requires_fenced_execution, AuthenticatedHost};
use crate::{BrokerError, BrokerResult, ClientFrame};

pub const MAX_PEER_POLICY_BYTES: usize = 64 * 1024;
const DENIED: &str = "scoped peer admission denied";

/// Constructed only by bounded, closed parsing. Credentials have no Debug or
/// serialization implementation and never leave this private lookup table.
pub struct PeerPolicy(Arc<RwLock<Vec<Arc<Peer>>>>);

/// Held only by the local owner of an opt-in pairing listener. Existing
/// broker listeners never expose a way to change their startup policy.
pub struct PairedWorkers(Arc<RwLock<Vec<Arc<Peer>>>>);

// Shutdown must also fence connections already accepted by the listener.
impl Drop for PairedWorkers {
    fn drop(&mut self) {
        if let Ok(peers) = self.0.read() {
            for peer in peers.iter() {
                peer.revoked.cancel();
            }
        }
    }
}

impl PairedWorkers {
    /// Add one independently authenticated serial worker. Never reassign a
    /// retired host or mailbox: delayed frames can still address either one.
    pub fn register(&self, policy: &[u8]) -> BrokerResult<()> {
        let mut input = PeerPolicy::validated(policy)?;
        let peer = input.pop().ok_or_else(denied)?;
        if !input.is_empty()
            || peer.max_slots != Some(1)
            || peer
                .host_capabilities
                .as_ref()
                .and_then(|c| c.allowed_permission_modes.as_ref())
                .is_none_or(|m| m.len() != 1)
            || !peer.presence.is_empty()
            || !peer.cancel.is_empty()
        {
            return Err(denied());
        }
        let mut peers = self.0.write().map_err(|_| denied())?;
        if peers.len() >= 64
            || peers.iter().any(|p| {
                p.host == peer.host || p.mailbox == peer.mailbox || p.credential == peer.credential
            })
        {
            return Err(denied());
        }
        peers.push(Arc::new(peer));
        Ok(())
    }

    pub fn revoke(&self, host: &str) {
        if let Ok(peers) = self.0.read() {
            for p in peers
                .iter()
                .filter(|p| p.max_slots.is_some() && p.host == host)
            {
                p.revoked.cancel();
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyInput {
    peers: Vec<Peer>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Peer {
    #[serde(skip)]
    revoked: CancellationToken,
    credential: String,
    host: String,
    mailbox: String,
    #[serde(default)]
    role: Option<String>,
    expires_at: DateTime<Utc>,
    /// Static, operator-owned capacity policy. Worker Subscribe frames cannot
    /// supply or widen these fields.
    #[serde(default)]
    host_capabilities: Option<WorkerHostCapabilities>,
    #[serde(default)]
    max_slots: Option<u16>,
    destinations: Vec<Destination>,
    #[serde(default)]
    cancel: Vec<String>,
    #[serde(default)]
    presence: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Destination {
    mailbox: String,
    kinds: Vec<InboxKind>,
}

fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
}
fn mailbox_identifier(s: &str) -> bool {
    identifier(s) && !s.bytes().any(|b| b.is_ascii_uppercase())
}
fn identifiers(values: &[String]) -> bool {
    values.len() <= 16
        && values.iter().all(|s| identifier(s))
        && values.iter().collect::<HashSet<_>>().len() == values.len()
}
fn denied() -> BrokerError {
    BrokerError::Auth(DENIED.into())
}

impl PeerPolicy {
    /// A sender's destination grant cannot circumvent the receiving worker's
    /// mode restriction, including while that worker has no live subscription.
    pub(crate) fn denies_unfenced_execution(&self, to: &str, kind: InboxKind) -> bool {
        is_unfenced_execution(kind)
            && self.0.read().map_or(true, |peers| {
                peers.iter().any(|peer| {
                    peer.mailbox == to && requires_fenced_execution(peer.host_capabilities.as_ref())
                })
            })
    }

    pub fn from_json(bytes: &[u8]) -> BrokerResult<Self> {
        Ok(Self(Arc::new(RwLock::new(
            Self::validated(bytes)?.into_iter().map(Arc::new).collect(),
        ))))
    }

    pub fn with_pairing(bytes: &[u8]) -> BrokerResult<(Self, PairedWorkers)> {
        let policy = Self::from_json(bytes)?;
        let workers = PairedWorkers(policy.0.clone());
        Ok((policy, workers))
    }

    fn validated(bytes: &[u8]) -> BrokerResult<Vec<Peer>> {
        let input: PolicyInput = if bytes.len() <= MAX_PEER_POLICY_BYTES {
            serde_json::from_slice(bytes).map_err(|_| denied())?
        } else {
            return Err(denied());
        };
        let mut credentials = HashSet::new();
        let mut mailboxes = HashSet::new();
        let mut capacity_hosts = HashSet::new();
        if input.peers.is_empty() || input.peers.len() > 64 {
            return Err(denied());
        }
        for peer in &input.peers {
            let mut targets = HashSet::new();
            if !(32..=256).contains(&peer.credential.len())
                || !peer.credential.bytes().all(|b| b.is_ascii_graphic())
                || !credentials.insert(&peer.credential)
                || !mailboxes.insert(&peer.mailbox)
                || !identifier(&peer.host)
                || !mailbox_identifier(&peer.mailbox)
                || peer.role.as_deref().is_some_and(|s| !identifier(s))
                || peer.host_capabilities.is_some() != peer.max_slots.is_some()
                // The durable registry has one slot ledger per host identity.
                || (peer.max_slots.is_some() && !capacity_hosts.insert(&peer.host))
                || peer
                    .host_capabilities
                    .as_ref()
                    .is_some_and(|capabilities| capabilities.validate().is_err())
                || peer
                    .max_slots
                    .is_some_and(|slots| slots == 0 || slots > MAX_WORKER_HOST_SLOTS)
                || !identifiers(&peer.cancel)
                || !peer.cancel.iter().all(|s| mailbox_identifier(s))
                || !identifiers(&peer.presence)
                || peer.destinations.len() > 16
                || peer.destinations.iter().any(|d| {
                    !mailbox_identifier(&d.mailbox)
                        || !targets.insert(&d.mailbox)
                        || d.kinds.is_empty()
                        || d.kinds
                            .iter()
                            .enumerate()
                            .any(|(i, k)| d.kinds[..i].contains(k))
                })
            {
                return Err(denied());
            }
        }
        Ok(input.peers)
    }

    pub(crate) fn capture(&self, agent: &AgentRef, token: &str) -> BrokerResult<CapturedPeer> {
        let peers = self.0.read().map_err(|_| denied())?;
        let peer = peers
            .iter()
            .find(|p| p.credential == token)
            .ok_or_else(denied)?;
        if agent.session_id != peer.mailbox || agent.role != peer.role {
            return Err(denied());
        }
        let remaining = (peer.expires_at - Utc::now())
            .to_std()
            .map_err(|_| denied())?;
        let deadline = Instant::now().checked_add(remaining).ok_or_else(denied)?;
        let captured = CapturedPeer {
            peer: Arc::clone(peer),
            deadline,
        };
        captured.live()?;
        Ok(captured)
    }
}

pub(crate) struct CapturedPeer {
    peer: Arc<Peer>,
    pub(crate) deadline: Instant,
}
impl CapturedPeer {
    pub(crate) async fn expired(&self) {
        tokio::select! {
            _ = self.peer.revoked.cancelled() => (),
            _ = tokio::time::sleep_until(self.deadline) => (),
        }
    }
    pub(crate) fn authenticated_host(&self) -> AuthenticatedHost {
        AuthenticatedHost {
            host_ref: self.peer.host.clone(),
            credential_expires_at: self.peer.expires_at.to_owned(),
            host_capabilities: self.peer.host_capabilities.clone(),
            max_slots: self.peer.max_slots,
        }
    }

    pub(crate) fn live(&self) -> BrokerResult<()> {
        if self.peer.revoked.is_cancelled()
            || Utc::now() >= self.peer.expires_at
            || Instant::now() >= self.deadline
        {
            Err(denied())
        } else {
            Ok(())
        }
    }
    pub(crate) fn permits_fenced_run(&self, mailbox: &str) -> bool {
        self.destination(mailbox, InboxKind::FencedRun)
    }

    fn destination(&self, to: &str, kind: InboxKind) -> bool {
        mailbox_identifier(to)
            && self
                .peer
                .destinations
                .iter()
                .any(|d| d.mailbox == to && d.kinds.contains(&kind))
    }
    fn batch(&self, batch: &ActorEventBatch) -> bool {
        batch.validate().is_ok()
            && batch.source_actor_id.as_deref() == Some(self.peer.mailbox.as_str())
            && batch
                .source_node_id
                .as_deref()
                .is_none_or(|s| s == self.peer.host)
            && batch.activation_id.as_deref().is_none_or(identifier)
            && batch.logical_session.as_ref().is_none_or(|s| {
                identifier(&s.session_id)
                    && identifier(&s.root_session_id)
                    && s.parent_session_id.as_deref().is_none_or(identifier)
            })
    }
    pub(crate) fn admit(&self, frame: &ClientFrame) -> BrokerResult<()> {
        self.live()?;
        let allowed = match frame {
            ClientFrame::Hello { .. } => false,
            ClientFrame::Subscribe | ClientFrame::SubscribeEnvironmentLeaseV1 => true,
            ClientFrame::Ack { id } => identifier(id.as_str()),
            ClientFrame::AckWithReceipt { id, request_id } => {
                identifier(id.as_str()) && identifier(request_id.as_str())
            }
            ClientFrame::Cancel { to, correlation_id } => {
                mailbox_identifier(to)
                    && identifier(correlation_id.as_str())
                    && self.peer.cancel.contains(to)
            }
            ClientFrame::ListConnected { role }
            | ClientFrame::ListFencedRunDestinations { role } => {
                identifier(role) && self.peer.presence.contains(role)
            }
            ClientFrame::ObserveHost {
                request_id,
                mailbox,
                role,
                include_capacity,
            } => {
                identifier(request_id.as_str())
                    && identifier(role)
                    && ((self.peer.presence.contains(role)
                        && (self.destination(mailbox, InboxKind::Run)
                            || self.destination(mailbox, InboxKind::FencedRun)))
                        // A worker may verify that its own subscribed generation
                        // still owns a queued FencedRun before admitting it.
                        // This grants no visibility into another mailbox.
                        || (!include_capacity
                            && mailbox == &self.peer.mailbox
                            && self.peer.role.as_deref() == Some(role.as_str())))
            }
            ClientFrame::Deliver { to, message } => {
                self.destination(to, message.kind)
                    && identifier(message.id.as_str())
                    && message
                        .correlation_id
                        .as_ref()
                        .is_none_or(|id| identifier(id.as_str()))
                    && message.from.session_id == self.peer.mailbox
                    && message.from.role == self.peer.role
                    && (message.kind != InboxKind::Event
                        || serde_json::from_value::<ActorEventBatch>(message.body.clone())
                            .is_ok_and(|b| b.qos == ActorEventQos::Durable && self.batch(&b)))
            }
            ClientFrame::PublishEventBatch {
                to,
                correlation_id,
                batch,
            } => {
                self.destination(to, InboxKind::Event)
                    && identifier(correlation_id.as_str())
                    && batch.qos != ActorEventQos::Durable
                    && self.batch(batch)
            }
        };
        if allowed {
            Ok(())
        } else {
            Err(denied())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_subagent::MsgId;
    use serde_json::json;

    #[test]
    fn host_observation_authority_requires_presence_and_exact_run_target() {
        let token = "parent-fixture-credential-000000000001";
        let policy = |kinds: &[&str], presence: &[&str]| {
            PeerPolicy::from_json(
                &serde_json::to_vec(&json!({"peers":[{
                    "credential":token,"host":"trusted-host","mailbox":"parent",
                    "role":"parent","expires_at":Utc::now()+chrono::Duration::minutes(5),
                    "destinations":[{"mailbox":"worker","kinds":kinds}],
                    "cancel":[],"presence":presence
                }]}))
                .unwrap(),
            )
            .unwrap()
        };
        let agent = AgentRef {
            session_id: "parent".into(),
            role: Some("parent".into()),
        };
        let frame = ClientFrame::ObserveHost {
            request_id: MsgId::new(),
            mailbox: "worker".into(),
            role: "worker".into(),
            include_capacity: false,
        };
        let allowed = policy(&["run"], &["worker"])
            .capture(&agent, token)
            .unwrap();
        assert_eq!(allowed.authenticated_host().host_ref, "trusted-host");
        assert!(allowed.admit(&frame).is_ok());
        for denied in [
            ClientFrame::ObserveHost {
                request_id: MsgId::new(),
                mailbox: "other".into(),
                role: "worker".into(),
                include_capacity: false,
            },
            ClientFrame::ObserveHost {
                request_id: MsgId::new(),
                mailbox: "worker".into(),
                role: "other".into(),
                include_capacity: false,
            },
            ClientFrame::ObserveHost {
                request_id: MsgId::new(),
                mailbox: "WORKER".into(),
                role: "worker".into(),
                include_capacity: false,
            },
        ] {
            assert!(allowed.admit(&denied).is_err());
        }
        assert!(policy(&["ask"], &["worker"])
            .capture(&agent, token)
            .unwrap()
            .admit(&frame)
            .is_err());
        assert!(policy(&["run"], &[])
            .capture(&agent, token)
            .unwrap()
            .admit(&frame)
            .is_err());
    }

    #[test]
    fn worker_can_observe_only_its_own_generation_without_capacity() {
        let token = "worker-fixture-credential-000000000001";
        let policy = PeerPolicy::from_json(
            &serde_json::to_vec(&json!({"peers":[{
                "credential":token,"host":"worker-host","mailbox":"worker",
                "role":"worker","expires_at":Utc::now()+chrono::Duration::minutes(5),
                "destinations":[],"cancel":[],"presence":[]
            }]}))
            .unwrap(),
        )
        .unwrap();
        let captured = policy
            .capture(
                &AgentRef {
                    session_id: "worker".into(),
                    role: Some("worker".into()),
                },
                token,
            )
            .unwrap();
        let observe = |mailbox: &str, role: &str, include_capacity| ClientFrame::ObserveHost {
            request_id: MsgId::new(),
            mailbox: mailbox.into(),
            role: role.into(),
            include_capacity,
        };
        assert!(captured.admit(&observe("worker", "worker", false)).is_ok());
        assert!(captured.admit(&observe("other", "worker", false)).is_err());
        assert!(captured.admit(&observe("worker", "other", false)).is_err());
        assert!(captured.admit(&observe("worker", "worker", true)).is_err());
    }

    #[test]
    fn paired_worker_revocation_is_permanent_and_scoped() {
        let expiry = Utc::now() + chrono::Duration::minutes(5);
        let root = "paired-parent-fixture-00000000000000001";
        let worker = "paired-worker-fixture-00000000000000001";
        let parent = json!({"peers":[{"credential":root,"mailbox":"host","host":"host","expires_at":expiry,"destinations":[]}]});
        let (policy, authority) = PeerPolicy::with_pairing(parent.to_string().as_bytes()).unwrap();
        let host = policy
            .capture(
                &AgentRef {
                    session_id: "host".into(),
                    role: None,
                },
                root,
            )
            .unwrap();
        let mut registration = json!({"peers":[{
            "credential":worker,"mailbox":"paired-1","role":"worker","host":"worker-1",
            "expires_at":expiry,"destinations":[],"max_slots":1,
            "host_capabilities":{"placement_class":"remote","project_ids":[],"allow_unscoped_project":true,
              "trust_zone":"paired","workspace_labels":["dedicated"],"executors":["bamboo-runtime"],"tools":[],
              "network_zones":["private"],"network_isolation":false,"allowed_permission_modes":["plan","default"]}
        }]});
        let add = |value: &serde_json::Value| authority.register(value.to_string().as_bytes());
        assert!(add(&registration).is_err());
        registration["peers"][0]["host_capabilities"]["allowed_permission_modes"] = json!(["plan"]);
        add(&registration).unwrap();
        let agent = AgentRef {
            session_id: "paired-1".into(),
            role: Some("worker".into()),
        };
        let active = policy.capture(&agent, worker).unwrap();
        assert!(active.live().is_ok());
        authority.revoke("worker-1");
        assert!(active.live().is_err());
        assert!(policy.capture(&agent, worker).is_err());
        assert!(add(&registration).is_err());
        assert!(host.live().is_ok());
        drop(authority);
        assert!(host.live().is_err());
    }

    #[test]
    fn capacity_attestation_requires_complete_valid_operator_policy() {
        let base = json!({"peers":[{
            "credential":"worker-fixture-credential-000000001",
            "host":"trusted-host","mailbox":"worker","role":"worker",
            "expires_at":Utc::now()+chrono::Duration::minutes(5),
            "destinations":[],"cancel":[],"presence":[]
        }]});
        let parsed =
            |value: serde_json::Value| PeerPolicy::from_json(&serde_json::to_vec(&value).unwrap());
        let mut only_slots = base.clone();
        only_slots["peers"][0]["max_slots"] = json!(2);
        assert!(parsed(only_slots).is_err());
        let mut only_capabilities = base.clone();
        only_capabilities["peers"][0]["host_capabilities"] = json!({
            "placement_class":"remote","project_ids":["project-a"],
            "allow_unscoped_project":false,"trust_zone":"trusted",
            "workspace_labels":["clean-git"],"executors":["bamboo-runtime"],
            "tools":[],"network_zones":[],"network_isolation":true
        });
        assert!(parsed(only_capabilities.clone()).is_err());
        only_capabilities["peers"][0]["max_slots"] = json!(0);
        assert!(parsed(only_capabilities.clone()).is_err());
        only_capabilities["peers"][0]["max_slots"] = json!(1);
        assert!(parsed(only_capabilities.clone()).is_ok());
        let mut other = only_capabilities["peers"][0].clone();
        other["mailbox"] = json!("worker-b");
        other["credential"] = json!("worker-fixture-credential-000000002");
        only_capabilities["peers"]
            .as_array_mut()
            .unwrap()
            .push(other);
        assert!(parsed(only_capabilities.clone()).is_err());
        only_capabilities["peers"][1]["host"] = json!("another-host");
        assert!(parsed(only_capabilities).is_ok());
    }
}
