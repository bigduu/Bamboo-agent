//! Remote Cluster Fabric configuration: operator-managed nodes & clusters.
//!
//! A **node** is one machine (local or SSH-reachable) that bamboo can deploy a
//! `broker-agent` worker onto; a **cluster** is a named group of node ids used
//! for disclosure/grouping. This is the L1 *operator* data model (RFC v2 §3):
//! persistent, additive, back-compat (absent ⇒ empty).
//!
//! Secrets (SSH password / private key / passphrase) are encrypted at rest with
//! the same AES-256-GCM pattern as [`crate::config::EnvVarEntry`]: a plaintext
//! field hydrated in memory, an `*_encrypted` field on disk, plaintext cleared
//! before serialization. See [`Config::hydrate_cluster_fabric_from_encrypted`],
//! [`Config::refresh_cluster_fabric_encrypted`],
//! [`Config::sanitize_cluster_fabric_for_disk`].
//!
//! NOTE: the deploy engine (P2) is not wired here — `NodeState` is engine-owned
//! and stays `None` until a deploy runs. This module is purely the persisted
//! registry + its crypto.

use crate::config_store::{invalid_if, RequiredConfig};
use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::config_crypto::{
    hydrate_legacy_credential, legacy_crypto_store_error, LegacyCredentialError,
};
use crate::config_store::ConfigStoreResult;
use crate::credential_store::{credential_ref, CredentialRef};

/// The persisted cluster fabric: clusters (groups) + nodes (machines).
///
/// Additive and back-compat: an absent `cluster_fabric` key deserializes to the
/// empty default and never appears on disk (`skip_serializing_if`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterFabricConfig {
    /// Named groups of node ids (the disclosure/grouping unit).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clusters: Vec<Cluster>,
    /// The registered machines.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<Node>,
    /// Stable references to SSH secrets, keyed by the node's immutable id.
    ///
    /// Runtime plaintext remains in [`SshAuth`], while ordinary configuration
    /// persists only these references and truthful configured metadata. The
    /// legacy `*_encrypted` fields remain readable during migration but are not
    /// the authority for newly isolated credentials.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub credential_refs: BTreeMap<String, ClusterNodeCredentialRefs>,
    /// Seconds between background health probes of Running/Unreachable nodes.
    /// Omitted → the built-in default (30s); `0` disables the health monitor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health_interval_secs: Option<u64>,
}

/// Default health-probe cadence when `health_interval_secs` is unset.
pub const DEFAULT_HEALTH_INTERVAL_SECS: u64 = 30;

impl ClusterFabricConfig {
    /// True when there are no clusters and no nodes (the serialize-skip gate).
    pub fn is_empty(&self) -> bool {
        self.clusters.is_empty() && self.nodes.is_empty() && self.credential_refs.is_empty()
    }

    /// Resolve the health-monitor cadence: `None` when disabled (`0`), else the
    /// configured seconds or the [`DEFAULT_HEALTH_INTERVAL_SECS`] default.
    pub fn health_interval(&self) -> Option<std::time::Duration> {
        match self.health_interval_secs {
            Some(0) => None,
            Some(s) => Some(std::time::Duration::from_secs(s)),
            None => Some(std::time::Duration::from_secs(DEFAULT_HEALTH_INTERVAL_SECS)),
        }
    }

    /// Look up a node by id.
    pub fn node(&self, id: &str) -> Option<&Node> {
        self.nodes.iter().find(|n| n.id == id)
    }

    /// Mutable node lookup by id.
    pub fn node_mut(&mut self, id: &str) -> Option<&mut Node> {
        self.nodes.iter_mut().find(|n| n.id == id)
    }

    /// Look up a cluster by name.
    pub fn cluster(&self, name: &str) -> Option<&Cluster> {
        self.clusters.iter().find(|c| c.name == name)
    }

    /// Drop metadata for nodes that no longer exist. Credential refs remain an
    /// inert persistence seam until the cluster exact transaction is wired;
    /// callers must prune them whenever a node collection is replaced.
    pub fn prune_orphaned_credential_refs(&mut self) {
        let node_ids = self
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        self.credential_refs
            .retain(|node_id, _| node_ids.contains(node_id.as_str()));
    }
}

/// Metadata for one node's isolated SSH credentials.
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterNodeCredentialRefs {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_credential_ref: Option<CredentialRef>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub password_configured: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key_credential_ref: Option<CredentialRef>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub private_key_configured: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passphrase_credential_ref: Option<CredentialRef>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub passphrase_configured: bool,
}

impl std::fmt::Debug for ClusterNodeCredentialRefs {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClusterNodeCredentialRefs")
            .field(
                "password_reference_present",
                &self.password_credential_ref.is_some(),
            )
            .field("password_configured", &self.password_configured)
            .field(
                "private_key_reference_present",
                &self.private_key_credential_ref.is_some(),
            )
            .field("private_key_configured", &self.private_key_configured)
            .field(
                "passphrase_reference_present",
                &self.passphrase_credential_ref.is_some(),
            )
            .field("passphrase_configured", &self.passphrase_configured)
            .finish()
    }
}

impl ClusterNodeCredentialRefs {
    pub fn references(&self) -> impl Iterator<Item = &CredentialRef> {
        [
            self.password_credential_ref.as_ref(),
            self.private_key_credential_ref.as_ref(),
            self.passphrase_credential_ref.as_ref(),
        ]
        .into_iter()
        .flatten()
    }

    pub fn is_empty(&self) -> bool {
        self.references().next().is_none()
            && !self.password_configured
            && !self.private_key_configured
            && !self.passphrase_configured
    }
}

/// Explicit operator intent for one isolated cluster credential.
///
/// Deliberately does not implement `Debug` or serialization: replacement
/// values are request-only secret material and must never enter ordinary
/// configuration documents, logs, events, or diagnostics.
#[derive(Clone, PartialEq, Eq)]
pub enum ClusterCredentialAction {
    Keep,
    Replace(String),
    Clear,
}

/// Explicit password/private-key/passphrase actions for one node mutation.
///
/// Every HTTP mutation supplies all three actions, so an omitted field can
/// never ambiguously mean both "keep" and "clear".
#[derive(Clone, PartialEq, Eq)]
pub struct ClusterNodeCredentialIntents {
    pub password: ClusterCredentialAction,
    pub private_key: ClusterCredentialAction,
    pub passphrase: ClusterCredentialAction,
}

impl ClusterNodeCredentialIntents {
    pub fn clear_all() -> Self {
        Self {
            password: ClusterCredentialAction::Clear,
            private_key: ClusterCredentialAction::Clear,
            passphrase: ClusterCredentialAction::Clear,
        }
    }
}

pub fn cluster_password_credential_ref(node_id: &str) -> ConfigStoreResult<CredentialRef> {
    credential_ref("cluster", node_id, "password")
}

pub fn cluster_private_key_credential_ref(node_id: &str) -> ConfigStoreResult<CredentialRef> {
    credential_ref("cluster", node_id, "private_key")
}

pub fn cluster_passphrase_credential_ref(node_id: &str) -> ConfigStoreResult<CredentialRef> {
    credential_ref("cluster", node_id, "passphrase")
}

/// A named group of node ids. Clusters carry no credentials — they are pure
/// grouping for disclosure and operator organization.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Cluster {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_ids: Vec<String>,
}

/// One machine: where it is (`placement`), how much we trust it (`trust_level`),
/// what to launch (`deploy`), and engine-owned live `state`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Node {
    /// Stable unique id (uuid). The `ask_agent`/dispatch handle the agent uses.
    pub id: String,
    /// Human label, e.g. "gpu-1".
    pub label: String,
    /// Local (localhost, no SSH) or Ssh (remote) — the ONLY local/remote diff.
    pub placement: NodePlacement,
    /// Default `Trusted` (own infra ⇒ ship creds). `Untrusted` ⇒ proxy-home (future).
    #[serde(default)]
    pub trust_level: TrustLevel,
    /// What to launch + which artifact to upload.
    #[serde(default)]
    pub deploy: DeployProfile,
    /// Engine-owned live state (status/worker/health). `None` until first deploy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<NodeState>,
    /// Operator on/off switch (a disabled node is hidden from dispatch).
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[cfg(any(test, feature = "test-utils"))]
impl Node {
    /// Enabled, trusted test node with no deployed runtime.
    pub fn trusted_for_test(id: String, label: String, placement: NodePlacement) -> Self {
        Self {
            id,
            label,
            placement,
            trust_level: TrustLevel::Trusted,
            deploy: DeployProfile::default(),
            state: None,
            enabled: true,
        }
    }
}

fn default_true() -> bool {
    true
}

/// Where a node lives. `remote = local + {ssh connect, upload, reverse tunnel}`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NodePlacement {
    /// localhost → `LocalProcessDeployer`; no ssh/upload/tunnel.
    #[default]
    Local,
    /// remote → russh/system-ssh deployer + binary upload + reverse tunnel.
    Ssh(SshTarget),
}

/// Trust posture for credential handling (RFC v2 §7).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TrustLevel {
    /// Own infra: OK to sync provider/MCP creds to the node (default).
    #[default]
    Trusted,
    /// Future: proxy LLM/MCP calls home so no secret leaves the orchestrator.
    Untrusted,
}

/// SSH connection target for a remote node. Secrets live in `auth`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SshTarget {
    pub host: String,
    #[serde(default = "default_ssh_port")]
    pub port: u16,
    pub username: String,
    pub auth: SshAuth,
    /// TOFU-pinned host key fingerprint; a changed key is rejected as MITM.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_key_fingerprint: Option<String>,
}

fn default_ssh_port() -> u16 {
    22
}

/// How to authenticate the SSH connection. Secret material is encrypted at rest
/// (the `*_encrypted` fields); plaintext is hydrated in memory and cleared
/// before disk, exactly like [`crate::config::EnvVarEntry`].
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum SshAuth {
    /// Use the bamboo host's own ssh agent/config (→ system-ssh deployer). No
    /// stored secret — delegated to the host. This is the only auth method the
    /// existing system-`ssh` `SshDeployer` can serve.
    SystemSshConfig,
    /// Stored password.
    Password {
        /// Plaintext — hydrated in memory, empty on disk.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        password: String,
        /// Ciphertext on disk.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        password_encrypted: Option<String>,
    },
    /// Private key — either inline PEM (secret, encrypted) or an on-host path
    /// (not a secret). An optional passphrase is always a secret.
    PrivateKey {
        /// Inline PEM plaintext — hydrated in memory, empty on disk.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        private_key: String,
        /// Ciphertext of the inline PEM on disk.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        private_key_encrypted: Option<String>,
        /// Path to a key file on the bamboo host (NOT a secret).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        private_key_path: Option<String>,
        /// Optional key passphrase plaintext — hydrated in memory, empty on disk.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        passphrase: String,
        /// Ciphertext of the passphrase on disk.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        passphrase_encrypted: Option<String>,
    },
}

impl SshAuth {
    // Patch input rejects even whitespace, while the section validator accepts
    // blank legacy plaintext. Encrypted fields must be absent in either case.
    pub(crate) fn contains_credentials(&self, has_text: impl Fn(&str) -> bool) -> bool {
        match self {
            Self::SystemSshConfig => false,
            Self::Password {
                password,
                password_encrypted,
            } => has_text(password) || password_encrypted.is_some(),
            Self::PrivateKey {
                private_key,
                private_key_encrypted,
                passphrase,
                passphrase_encrypted,
                ..
            } => {
                has_text(private_key)
                    || private_key_encrypted.is_some()
                    || has_text(passphrase)
                    || passphrase_encrypted.is_some()
            }
        }
    }
}

impl std::fmt::Debug for SshAuth {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SystemSshConfig => formatter.write_str("SystemSshConfig"),
            Self::Password {
                password,
                password_encrypted,
            } => formatter
                .debug_struct("Password")
                .field("password_configured", &!password.is_empty())
                .field(
                    "legacy_password_ciphertext_present",
                    &password_encrypted.is_some(),
                )
                .finish(),
            Self::PrivateKey {
                private_key,
                private_key_encrypted,
                private_key_path,
                passphrase,
                passphrase_encrypted,
            } => formatter
                .debug_struct("PrivateKey")
                .field("inline_private_key_configured", &!private_key.is_empty())
                .field(
                    "legacy_private_key_ciphertext_present",
                    &private_key_encrypted.is_some(),
                )
                .field("private_key_path", private_key_path)
                .field("passphrase_configured", &!passphrase.is_empty())
                .field(
                    "legacy_passphrase_ciphertext_present",
                    &passphrase_encrypted.is_some(),
                )
                .finish(),
        }
    }
}

/// What to launch on the node + which artifact to upload (RFC v2 §6).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeployProfile {
    /// PEM trust roots already installed on this node for its WSS broker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_ca_cert: Option<String>,
    /// Local-on-bamboo-host binary path to SFTP-upload (correct remote arch).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_path: Option<String>,
    /// Expected sha256 of the artifact (idempotent redeploy / integrity).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_sha256: Option<String>,
    /// Remote install dir (default `~/.bamboo-deploy`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_dir: Option<String>,
    /// Role the broker-agent runs as.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_role: Option<String>,
    /// Model override for the deployed worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Workspace override for the deployed worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    /// Auto-redeploy this node when the health monitor finds its worker gone
    /// (opt-in; only recovers a node that WAS Running, never a user-Stopped one).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_recover: bool,
}

impl DeployProfile {
    /// The role registered by a resident Worker when no override is configured.
    pub fn worker_role(&self) -> &str {
        self.default_role.as_deref().unwrap_or("general-purpose")
    }
}

/// Engine-owned live state. Written by the deploy engine (P2), not the operator.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeState {
    pub status: NodeStatus,
    /// Broker mailbox id (the `ask_agent` target) once deployed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    /// Name of the encrypted env var holding this node's broker token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<String>,
    /// RFC3339 timestamps + last error, all optional.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_health: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Lifecycle status of a node's worker.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    #[default]
    NotDeployed,
    Deploying,
    Running,
    Unreachable,
    Stopped,
    Failed,
}

// ── Crypto: mirror the env-vars AES-256-GCM at-rest pattern ────────────────

// A borrowed view keeps the runtime value, legacy copy and server-owned
// reference together. A file path is placement metadata, never key material.
struct SshCredential<'a> {
    plaintext: &'a mut String,
    ciphertext: &'a mut Option<String>,
    reference: Option<&'a CredentialRef>,
    configured: bool,
    canonical: fn(&str) -> ConfigStoreResult<CredentialRef>,
}

impl NodePlacement {
    fn credentials_mut<'a>(
        &'a mut self,
        refs: Option<&'a ClusterNodeCredentialRefs>,
    ) -> impl Iterator<Item = SshCredential<'a>> {
        let fields = match self {
            Self::Local => [None, None],
            Self::Ssh(target) => match &mut target.auth {
                SshAuth::SystemSshConfig => [None, None],
                SshAuth::Password {
                    password,
                    password_encrypted,
                } => [
                    Some(SshCredential {
                        plaintext: password,
                        ciphertext: password_encrypted,
                        reference: refs.and_then(|v| v.password_credential_ref.as_ref()),
                        configured: refs.is_some_and(|v| v.password_configured),
                        canonical: cluster_password_credential_ref,
                    }),
                    None,
                ],
                SshAuth::PrivateKey {
                    private_key,
                    private_key_encrypted,
                    passphrase,
                    passphrase_encrypted,
                    ..
                } => [
                    Some(SshCredential {
                        plaintext: private_key,
                        ciphertext: private_key_encrypted,
                        reference: refs.and_then(|v| v.private_key_credential_ref.as_ref()),
                        configured: refs.is_some_and(|v| v.private_key_configured),
                        canonical: cluster_private_key_credential_ref,
                    }),
                    Some(SshCredential {
                        plaintext: passphrase,
                        ciphertext: passphrase_encrypted,
                        reference: refs.and_then(|v| v.passphrase_credential_ref.as_ref()),
                        configured: refs.is_some_and(|v| v.passphrase_configured),
                        canonical: cluster_passphrase_credential_ref,
                    }),
                ],
            },
        };
        fields.into_iter().flatten()
    }
}

impl ClusterFabricConfig {
    fn credentials_mut(&mut self) -> impl Iterator<Item = SshCredential<'_>> {
        let refs = &self.credential_refs;
        self.nodes
            .iter_mut()
            .flat_map(move |node| node.placement.credentials_mut(refs.get(&node.id)))
    }
}

impl Config {
    /// Resolve isolated SSH credentials after the legacy migration has
    /// completed. Metadata is server-owned: every reference must be the
    /// canonical node-scoped reference for its auth field, must match the SSH
    /// auth variant, and must not be shared with another configuration
    /// consumer. Any validation or store failure leaves every cluster runtime
    /// secret empty.
    pub fn hydrate_cluster_credentials_from_store(
        &mut self,
        data_dir: &std::path::Path,
    ) -> ConfigStoreResult<()> {
        // Preserve the historical no-store-read path for clusters without
        // credential references. The validator still runs so inconsistent
        // configured flags, orphaned metadata, or stray plaintext fail closed.
        if !self
            .cluster_fabric
            .credential_refs
            .values()
            .any(|metadata| metadata.references().next().is_some())
        {
            return self.hydrate_cluster_credentials(None);
        }

        let store = crate::CredentialStore::open(data_dir);
        // One transaction lock performs readiness/recovery once and captures
        // one immutable document for every cluster reference.
        let (snapshot, _, _) = store.snapshot_with_health()?;
        self.hydrate_cluster_credentials(Some(&snapshot))
    }

    /// Resolve one cluster runtime from an immutable credential document
    /// captured under the credential migration lock. Compound transactions use
    /// this exact snapshot before admitting a later cross-process writer.
    pub(crate) fn hydrate_cluster_credentials_from_snapshot(
        &mut self,
        credentials: &crate::credential_store::CredentialDocumentLkg,
    ) -> ConfigStoreResult<()> {
        self.hydrate_cluster_credentials(Some(credentials))
    }

    fn hydrate_cluster_credentials(
        &mut self,
        credentials: Option<&crate::credential_store::CredentialDocumentLkg>,
    ) -> ConfigStoreResult<()> {
        // Clear every slot before the first fallible step. Node and field
        // positions are stable even before validating IDs and references.
        let mut prior_plaintext = BTreeMap::new();
        let mut legacy_ciphertext_present = false;
        for (index, node) in self.cluster_fabric.nodes.iter_mut().enumerate() {
            for (slot, value) in node.placement.credentials_mut(None).enumerate() {
                let previous = std::mem::take(value.plaintext);
                if !previous.trim().is_empty() {
                    prior_plaintext.insert((index, slot), previous);
                }
                legacy_ciphertext_present |= value
                    .ciphertext
                    .take()
                    .is_some_and(|s| !s.trim().is_empty());
            }
        }
        invalid_if(
            legacy_ciphertext_present,
            "legacy cluster credential appeared after migration",
        )?;

        let mut node_ids = BTreeSet::new();
        for node in &self.cluster_fabric.nodes {
            invalid_if(node.id.trim().is_empty(), "cluster node id is empty")?;
            invalid_if(
                !node_ids.insert(node.id.as_str()),
                "cluster node ids must be unique",
            )?;
        }
        for node_id in self.cluster_fabric.credential_refs.keys() {
            invalid_if(
                !node_ids.contains(node_id.as_str()),
                "cluster credential metadata references an unknown node",
            )?;
        }

        let mut requested = Vec::new();
        let mut seen_refs = BTreeSet::new();
        let consumer_counts = crate::credential_store::config_credential_ref_counts(self)?;
        let fabric = &mut self.cluster_fabric;
        let empty = ClusterNodeCredentialRefs::default();
        for (index, node) in fabric.nodes.iter_mut().enumerate() {
            let metadata = fabric.credential_refs.get(&node.id).unwrap_or(&empty);
            match &node.placement {
                NodePlacement::Local => {
                    invalid_if(
                        !metadata.is_empty(),
                        "local cluster node carries SSH credential metadata",
                    )?;
                }
                NodePlacement::Ssh(target) => match &target.auth {
                    SshAuth::SystemSshConfig => {
                        invalid_if(
                            !metadata.is_empty(),
                            "system SSH node carries stored credential metadata",
                        )?;
                    }
                    SshAuth::Password { .. } => {
                        invalid_if(
                            metadata.private_key_credential_ref.is_some()
                                || metadata.private_key_configured
                                || metadata.passphrase_credential_ref.is_some()
                                || metadata.passphrase_configured,
                            "cluster credential metadata does not match password auth",
                        )?;
                    }
                    SshAuth::PrivateKey { .. } => {
                        invalid_if(
                            metadata.password_credential_ref.is_some()
                                || metadata.password_configured,
                            "cluster credential metadata does not match private-key auth",
                        )?;
                    }
                },
            }
            for (slot, field) in node.placement.credentials_mut(Some(metadata)).enumerate() {
                let canonical = (field.canonical)(&node.id)?;
                let reference = field.reference;
                invalid_if(
                    field.configured != reference.is_some(),
                    "cluster credential configured metadata is inconsistent",
                )?;
                let Some(reference) = reference else {
                    continue;
                };
                invalid_if(
                    reference != &canonical,
                    "cluster credential reference is not canonical",
                )?;
                // The shared inventory includes this cluster metadata slot.
                // Exactly one consumer is therefore the expected exclusive
                // state; any additional consumer remains fail-closed.
                invalid_if(
                    consumer_counts.get(reference).copied().unwrap_or(0) != 1
                        || !seen_refs.insert(reference),
                    "cluster credential reference is shared by another config consumer",
                )?;
                requested.push(((index, slot), field.plaintext, reference));
            }
        }

        let mut resolved = Vec::with_capacity(requested.len());
        for (position, target, reference) in requested {
            let credentials =
                credentials.required("referenced cluster credential is unavailable")?;
            let secret = credentials
                .resolve(reference)?
                .required("referenced cluster credential is unavailable")?;
            let secret = secret.expose().to_string();
            if let Some(previous) = prior_plaintext.remove(&position) {
                invalid_if(
                    previous != secret,
                    "legacy cluster credential appeared after migration",
                )?;
            }
            resolved.push((target, secret));
        }
        invalid_if(
            !prior_plaintext.is_empty(),
            "legacy cluster credential appeared after migration",
        )?;
        // Do not publish even the first secret until all consumers resolve.
        for (target, secret) in resolved {
            *target = secret;
        }
        Ok(())
    }

    /// Remove legacy/cached cluster secrets from a runtime snapshot. Used both
    /// before store hydration and when migration readiness is unavailable.
    pub fn clear_cluster_runtime_credentials(&mut self) {
        for field in self.cluster_fabric.credentials_mut() {
            field.plaintext.clear();
            *field.ciphertext = None;
        }
    }

    pub fn hydrate_cluster_fabric_from_encrypted(&mut self) -> Result<(), LegacyCredentialError> {
        for field in self.cluster_fabric.credentials_mut() {
            if field.reference.is_none() {
                hydrate_legacy_credential(field.plaintext, field.ciphertext.as_deref())?;
            }
        }
        Ok(())
    }

    pub fn refresh_cluster_fabric_encrypted(&mut self) -> Result<()> {
        for field in self.cluster_fabric.credentials_mut() {
            if field.reference.is_some() {
                clear_shadowed_ciphertext(field.ciphertext)?;
            } else {
                refresh_field(field.plaintext, field.ciphertext)?;
            }
        }
        Ok(())
    }

    pub fn sanitize_cluster_fabric_for_disk(&mut self) {
        for field in self.cluster_fabric.credentials_mut() {
            field.plaintext.clear();
        }
    }
}

fn clear_shadowed_ciphertext(encrypted: &mut Option<String>) -> Result<()> {
    if encrypted.is_some() {
        // Preserve a legacy copy until the isolated credential key is available.
        crate::encryption::get_encryption_key().map_err(LegacyCredentialError::from)?;
        *encrypted = None;
    }
    Ok(())
}

/// (Re-)encrypt `plaintext` into `encrypted` when `plaintext` is non-empty.
/// An empty plaintext is left untouched so a redacted update keeps the secret.
fn refresh_field(plaintext: &str, encrypted: &mut Option<String>) -> Result<()> {
    if plaintext.trim().is_empty() {
        return Ok(());
    }
    *encrypted = Some(crate::encryption::encrypt(plaintext).map_err(|error| {
        legacy_crypto_store_error(error, || "cluster credential encryption failed".to_string())
    })?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ssh_node(id: &str, auth: SshAuth) -> Node {
        Node::trusted_for_test(
            id.to_string(),
            id.to_string(),
            NodePlacement::Ssh(SshTarget {
                host: "10.0.0.1".to_string(),
                port: 22,
                username: "deploy".to_string(),
                auth,
                host_key_fingerprint: None,
            }),
        )
    }

    #[test]
    fn empty_fabric_is_skipped_on_serialize() {
        let cfg = ClusterFabricConfig::default();
        assert!(cfg.is_empty());
    }

    #[test]
    fn credential_metadata_round_trips_without_secret_material() {
        let mut fabric = ClusterFabricConfig::default();
        fabric.credential_refs.insert(
            "node/with unsafe id".to_string(),
            ClusterNodeCredentialRefs {
                password_credential_ref: Some(
                    cluster_password_credential_ref("node/with unsafe id").unwrap(),
                ),
                password_configured: true,
                private_key_credential_ref: Some(
                    cluster_private_key_credential_ref("node/with unsafe id").unwrap(),
                ),
                private_key_configured: true,
                passphrase_credential_ref: Some(
                    cluster_passphrase_credential_ref("node/with unsafe id").unwrap(),
                ),
                passphrase_configured: true,
            },
        );

        let encoded = serde_json::to_string(&fabric).unwrap();
        assert!(encoded.contains("password_credential_ref"));
        assert!(encoded.contains("private_key_credential_ref"));
        assert!(encoded.contains("passphrase_credential_ref"));
        assert!(!encoded.contains("password_encrypted"));
        assert!(!encoded.contains("private_key_encrypted"));
        assert!(!encoded.contains("passphrase_encrypted"));
        let decoded: ClusterFabricConfig = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, fabric);
    }

    #[test]
    fn canonical_cluster_refs_are_node_scoped_and_injective() {
        let slash = cluster_password_credential_ref("node/a").unwrap();
        let dot = cluster_password_credential_ref("node.a").unwrap();
        assert_ne!(slash, dot);
        assert!(slash.as_str().starts_with("cluster."));
        assert!(slash.as_str().ends_with(".password"));
        assert_ne!(
            cluster_private_key_credential_ref("node/a").unwrap(),
            cluster_passphrase_credential_ref("node/a").unwrap()
        );
    }

    #[test]
    fn pruning_nodes_drops_orphaned_credential_metadata() {
        let mut fabric = ClusterFabricConfig::default();
        fabric
            .nodes
            .push(ssh_node("kept", SshAuth::SystemSshConfig));
        for id in ["kept", "deleted"] {
            fabric.credential_refs.insert(
                id.to_string(),
                ClusterNodeCredentialRefs {
                    password_credential_ref: Some(cluster_password_credential_ref(id).unwrap()),
                    password_configured: true,
                    ..ClusterNodeCredentialRefs::default()
                },
            );
        }

        fabric.prune_orphaned_credential_refs();
        assert!(fabric.credential_refs.contains_key("kept"));
        assert!(!fabric.credential_refs.contains_key("deleted"));
    }

    #[test]
    fn password_secret_round_trips_through_encrypt_sanitize_hydrate() {
        let mut config = Config::default();
        config.cluster_fabric.nodes.push(ssh_node(
            "n1",
            SshAuth::Password {
                password: "hunter2".to_string(),
                password_encrypted: None,
            },
        ));

        // Persist path: encrypt then sanitize (what save_to_dir does).
        config.refresh_cluster_fabric_encrypted().unwrap();
        config.sanitize_cluster_fabric_for_disk();

        // After sanitize: plaintext gone, ciphertext present.
        let NodePlacement::Ssh(t) = &config.cluster_fabric.nodes[0].placement else {
            panic!("expected ssh");
        };
        let SshAuth::Password {
            password,
            password_encrypted,
        } = &t.auth
        else {
            panic!("expected password auth");
        };
        assert!(password.is_empty(), "plaintext must be cleared for disk");
        assert!(password_encrypted.is_some(), "ciphertext must be stored");

        // Load path: hydrate restores plaintext.
        config.hydrate_cluster_fabric_from_encrypted().unwrap();
        let NodePlacement::Ssh(t) = &config.cluster_fabric.nodes[0].placement else {
            panic!("expected ssh");
        };
        let SshAuth::Password { password, .. } = &t.auth else {
            panic!("expected password auth");
        };
        assert_eq!(password, "hunter2", "plaintext restored on hydrate");
    }

    #[test]
    fn private_key_and_passphrase_round_trip() {
        let mut config = Config::default();
        config.cluster_fabric.nodes.push(ssh_node(
            "n2",
            SshAuth::PrivateKey {
                private_key: "-----BEGIN KEY-----xyz".to_string(),
                private_key_encrypted: None,
                private_key_path: None,
                passphrase: "pp".to_string(),
                passphrase_encrypted: None,
            },
        ));

        config.refresh_cluster_fabric_encrypted().unwrap();
        config.sanitize_cluster_fabric_for_disk();
        config.hydrate_cluster_fabric_from_encrypted().unwrap();

        let NodePlacement::Ssh(t) = &config.cluster_fabric.nodes[0].placement else {
            panic!("expected ssh");
        };
        let SshAuth::PrivateKey {
            private_key,
            passphrase,
            ..
        } = &t.auth
        else {
            panic!("expected private key auth");
        };
        assert_eq!(private_key, "-----BEGIN KEY-----xyz");
        assert_eq!(passphrase, "pp");
    }

    #[test]
    fn empty_plaintext_keeps_existing_ciphertext_on_refresh() {
        // Simulates a redacted update: the client returns an empty secret, and
        // we must NOT wipe the stored ciphertext.
        let mut config = Config::default();
        config.cluster_fabric.nodes.push(ssh_node(
            "n3",
            SshAuth::Password {
                password: "secret".to_string(),
                password_encrypted: None,
            },
        ));
        config.refresh_cluster_fabric_encrypted().unwrap();
        config.sanitize_cluster_fabric_for_disk();

        // Now plaintext is empty (as if loaded but not re-hydrated); refresh again.
        config.refresh_cluster_fabric_encrypted().unwrap();
        config.hydrate_cluster_fabric_from_encrypted().unwrap();

        let NodePlacement::Ssh(t) = &config.cluster_fabric.nodes[0].placement else {
            panic!("expected ssh");
        };
        let SshAuth::Password { password, .. } = &t.auth else {
            panic!("expected password auth");
        };
        assert_eq!(
            password, "secret",
            "ciphertext preserved across empty refresh"
        );
    }

    #[test]
    fn local_node_has_no_secrets_to_touch() {
        let mut config = Config::default();
        config.cluster_fabric.nodes.push(Node::trusted_for_test(
            "local".to_string(),
            "local".to_string(),
            NodePlacement::Local,
        ));
        // Should be a no-op, no panic.
        config.refresh_cluster_fabric_encrypted().unwrap();
        config.sanitize_cluster_fabric_for_disk();
        config.hydrate_cluster_fabric_from_encrypted().unwrap();
        assert_eq!(config.cluster_fabric.nodes.len(), 1);
    }

    #[test]
    fn isolated_cluster_credentials_hydrate_only_from_canonical_refs() {
        let _key = crate::encryption::set_test_encryption_key([0xb1; 32]);
        let dir = tempfile::tempdir().unwrap();
        let password_ref = cluster_password_credential_ref("password-node").unwrap();
        let key_ref = cluster_private_key_credential_ref("key-node").unwrap();
        let passphrase_ref = cluster_passphrase_credential_ref("key-node").unwrap();
        let store = crate::CredentialStore::open(dir.path());
        store
            .replace(
                password_ref.clone(),
                "password-secret",
                crate::CredentialSource::User,
                0,
            )
            .unwrap();
        store
            .replace(
                key_ref.clone(),
                "private-key-secret",
                crate::CredentialSource::User,
                1,
            )
            .unwrap();
        store
            .replace(
                passphrase_ref.clone(),
                "passphrase-secret",
                crate::CredentialSource::User,
                2,
            )
            .unwrap();

        let mut config = Config::default();
        config.cluster_fabric.nodes.push(ssh_node(
            "password-node",
            SshAuth::Password {
                password: String::new(),
                password_encrypted: None,
            },
        ));
        config.cluster_fabric.nodes.push(ssh_node(
            "key-node",
            SshAuth::PrivateKey {
                private_key: String::new(),
                private_key_encrypted: None,
                private_key_path: None,
                passphrase: String::new(),
                passphrase_encrypted: None,
            },
        ));
        config.cluster_fabric.credential_refs.insert(
            "password-node".to_string(),
            ClusterNodeCredentialRefs {
                password_credential_ref: Some(password_ref),
                password_configured: true,
                ..ClusterNodeCredentialRefs::default()
            },
        );
        config.cluster_fabric.credential_refs.insert(
            "key-node".to_string(),
            ClusterNodeCredentialRefs {
                private_key_credential_ref: Some(key_ref),
                private_key_configured: true,
                passphrase_credential_ref: Some(passphrase_ref),
                passphrase_configured: true,
                ..ClusterNodeCredentialRefs::default()
            },
        );

        config
            .hydrate_cluster_credentials_from_store(dir.path())
            .unwrap();
        let NodePlacement::Ssh(password_target) = &config.cluster_fabric.nodes[0].placement else {
            panic!("expected SSH node")
        };
        let SshAuth::Password { password, .. } = &password_target.auth else {
            panic!("expected password auth")
        };
        assert_eq!(password, "password-secret");
        let NodePlacement::Ssh(key_target) = &config.cluster_fabric.nodes[1].placement else {
            panic!("expected SSH node")
        };
        let SshAuth::PrivateKey {
            private_key,
            passphrase,
            ..
        } = &key_target.auth
        else {
            panic!("expected private-key auth")
        };
        assert_eq!(private_key, "private-key-secret");
        assert_eq!(passphrase, "passphrase-secret");

        config
            .hydrate_cluster_credentials_from_store(dir.path())
            .unwrap();
        config.refresh_cluster_fabric_encrypted().unwrap();
        config.sanitize_cluster_fabric_for_disk();
        let durable = serde_json::to_string(&config).unwrap();
        for forbidden in [
            "password-secret",
            "private-key-secret",
            "passphrase-secret",
            "password_encrypted",
            "private_key_encrypted",
            "passphrase_encrypted",
        ] {
            assert!(!durable.contains(forbidden), "persisted {forbidden}");
        }
    }

    #[test]
    fn recursive_config_debug_redacts_all_cluster_credential_forms() {
        let _key = crate::encryption::set_test_encryption_key([0xc7; 32]);
        let dir = tempfile::tempdir().unwrap();
        let password_ref = cluster_password_credential_ref("password-debug").unwrap();
        let key_ref = cluster_private_key_credential_ref("key-debug").unwrap();
        let passphrase_ref = cluster_passphrase_credential_ref("key-debug").unwrap();
        let store = crate::CredentialStore::open(dir.path());
        for (revision, (reference, value)) in [
            (&password_ref, "debug-password-plaintext"),
            (&key_ref, "debug-private-key-plaintext"),
            (&passphrase_ref, "debug-passphrase-plaintext"),
        ]
        .into_iter()
        .enumerate()
        {
            store
                .replace(
                    reference.clone(),
                    value,
                    crate::CredentialSource::User,
                    revision as u64,
                )
                .unwrap();
        }

        let mut config = Config::default();
        config.cluster_fabric.nodes.push(ssh_node(
            "password-debug",
            SshAuth::Password {
                password: String::new(),
                password_encrypted: None,
            },
        ));
        config.cluster_fabric.nodes.push(ssh_node(
            "key-debug",
            SshAuth::PrivateKey {
                private_key: String::new(),
                private_key_encrypted: None,
                private_key_path: Some("/safe/on-host/key".to_string()),
                passphrase: String::new(),
                passphrase_encrypted: None,
            },
        ));
        config.cluster_fabric.credential_refs.insert(
            "password-debug".to_string(),
            ClusterNodeCredentialRefs {
                password_credential_ref: Some(password_ref.clone()),
                password_configured: true,
                ..ClusterNodeCredentialRefs::default()
            },
        );
        config.cluster_fabric.credential_refs.insert(
            "key-debug".to_string(),
            ClusterNodeCredentialRefs {
                private_key_credential_ref: Some(key_ref.clone()),
                private_key_configured: true,
                passphrase_credential_ref: Some(passphrase_ref.clone()),
                passphrase_configured: true,
                ..ClusterNodeCredentialRefs::default()
            },
        );
        config
            .hydrate_cluster_credentials_from_store(dir.path())
            .unwrap();

        let NodePlacement::Ssh(password_target) = &mut config.cluster_fabric.nodes[0].placement
        else {
            panic!("expected password SSH node")
        };
        let SshAuth::Password {
            password_encrypted, ..
        } = &mut password_target.auth
        else {
            panic!("expected password auth")
        };
        *password_encrypted = Some("debug-password-ciphertext".to_string());

        let NodePlacement::Ssh(key_target) = &mut config.cluster_fabric.nodes[1].placement else {
            panic!("expected private-key SSH node")
        };
        let SshAuth::PrivateKey {
            private_key_encrypted,
            passphrase_encrypted,
            ..
        } = &mut key_target.auth
        else {
            panic!("expected private-key auth")
        };
        *private_key_encrypted = Some("debug-private-key-ciphertext".to_string());
        *passphrase_encrypted = Some("********debug-mask-sentinel".to_string());

        let recursive_debug = format!("{config:?}");
        let values_debug = format!("{:?}", *config);
        for forbidden in [
            "debug-password-plaintext",
            "debug-private-key-plaintext",
            "debug-passphrase-plaintext",
            "debug-password-ciphertext",
            "debug-private-key-ciphertext",
            "********debug-mask-sentinel",
            password_ref.as_str(),
            key_ref.as_str(),
            passphrase_ref.as_str(),
        ] {
            assert!(
                !recursive_debug.contains(forbidden),
                "Config Debug leaked {forbidden}"
            );
            assert!(
                !values_debug.contains(forbidden),
                "ConfigValues Debug leaked {forbidden}"
            );
        }
        assert!(recursive_debug.contains("password_configured: true"));
        assert!(recursive_debug.contains("inline_private_key_configured: true"));
        assert!(recursive_debug.contains("passphrase_configured: true"));
        assert!(recursive_debug.contains("legacy_password_ciphertext_present: true"));
        assert!(recursive_debug.contains("legacy_private_key_ciphertext_present: true"));
        assert!(recursive_debug.contains("legacy_passphrase_ciphertext_present: true"));
    }

    #[test]
    fn cluster_without_credential_refs_does_not_read_the_credential_document() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("credentials.json"), b"{invalid").unwrap();
        let mut config = Config::default();
        config
            .cluster_fabric
            .nodes
            .push(ssh_node("system-node", SshAuth::SystemSshConfig));

        config
            .hydrate_cluster_credentials_from_store(dir.path())
            .unwrap();
    }

    #[test]
    fn cluster_credential_snapshot_preserves_transaction_readiness_checks() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("config-credential-migration.json"),
            b"{invalid",
        )
        .unwrap();
        let reference = cluster_password_credential_ref("node").unwrap();
        let mut config = Config::default();
        config.cluster_fabric.nodes.push(ssh_node(
            "node",
            SshAuth::Password {
                password: String::new(),
                password_encrypted: None,
            },
        ));
        config.cluster_fabric.credential_refs.insert(
            "node".to_string(),
            ClusterNodeCredentialRefs {
                password_credential_ref: Some(reference),
                password_configured: true,
                ..ClusterNodeCredentialRefs::default()
            },
        );

        let error = config
            .hydrate_cluster_credentials_from_store(dir.path())
            .unwrap_err();
        assert!(error.to_string().contains("migration is pending"));
    }

    #[test]
    fn unavailable_or_shared_cluster_ref_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let reference = cluster_password_credential_ref("node").unwrap();
        let mut config = Config::default();
        config.cluster_fabric.nodes.push(ssh_node(
            "node",
            SshAuth::Password {
                password: String::new(),
                password_encrypted: None,
            },
        ));
        config.cluster_fabric.credential_refs.insert(
            "node".to_string(),
            ClusterNodeCredentialRefs {
                password_credential_ref: Some(reference.clone()),
                password_configured: true,
                ..ClusterNodeCredentialRefs::default()
            },
        );

        let error = config
            .hydrate_cluster_credentials_from_store(dir.path())
            .unwrap_err();
        assert!(error.to_string().contains("unavailable"));

        config.notifications.ntfy.credential_ref = Some(reference);
        config.notifications.ntfy.configured = true;
        let error = config
            .hydrate_cluster_credentials_from_store(dir.path())
            .unwrap_err();
        assert!(error.to_string().contains("shared"));
    }

    #[test]
    fn late_legacy_cluster_secret_is_rejected_and_cleared() {
        let dir = tempfile::tempdir().unwrap();
        let ciphertext = crate::encryption::encrypt("late-secret").unwrap();
        let mut config = Config::default();
        config.cluster_fabric.nodes.push(ssh_node(
            "node",
            SshAuth::Password {
                password: "late-plaintext".to_string(),
                password_encrypted: Some(ciphertext),
            },
        ));

        let error = config
            .hydrate_cluster_credentials_from_store(dir.path())
            .unwrap_err();
        assert!(error.to_string().contains("appeared after migration"));
        let NodePlacement::Ssh(target) = &config.cluster_fabric.nodes[0].placement else {
            panic!("expected SSH node")
        };
        let SshAuth::Password {
            password,
            password_encrypted,
        } = &target.auth
        else {
            panic!("expected password auth")
        };
        assert!(password.is_empty());
        assert!(password_encrypted.is_none());
    }
}
