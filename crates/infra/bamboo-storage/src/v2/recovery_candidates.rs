//! Scheduling hints only. Every selected recovery still locks and verifies the
//! canonical Session, Actor, and Inbox through their existing entry points.

use super::*;
use crate::v2::{
    recent_history::{file_version, FileVersion},
    root_context::ROOT_TOOL_AUTHORITY_PROOF_FILE,
    session_metadata, SessionIndexEntry, ACTOR_TREE_REVISION_FILE, RUNTIME_SIDECAR_FILE,
};
use bamboo_domain::SessionKind;
use tokio::io::AsyncReadExt;

const MAX_ACTOR_PROBE_BYTES: u64 = 64 * 1024;

#[derive(Debug, thiserror::Error)]
#[error("Session terminal identity mismatch: {0}")]
struct RecoveryIdentityMismatch(&'static str);

pub(super) fn terminal_actor_observation_error(error: ActorDirectoryError) -> io::Error {
    match error {
        // Actor observation uses InvalidIdentity for a persisted Project ID
        // that cannot be parsed. Other read and census failures retain their type.
        ActorDirectoryError::InvalidIdentity => {
            io::Error::other(RecoveryIdentityMismatch("project_id is malformed"))
        }
        error => io::Error::other(error),
    }
}

/// Describe a deterministic terminal recovery failure. A scheduler must
/// confirm the same physical version before deferring its next inspection.
pub fn terminal_recovery_blocked_detail(error: &io::Error) -> Option<&'static str> {
    let cause = error.get_ref()?;
    if let Some(error) = cause.downcast_ref::<RecoveryIdentityMismatch>() {
        return Some(error.0);
    }
    match cause.downcast_ref::<ActorDirectoryError>()? {
        ActorDirectoryError::RootTerminalFactInvalid(detail) => Some(detail),
        _ => None,
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct TerminalRecoveryVersion {
    directory: PathBuf,
    created_at: DateTime<Utc>,
    files: [Option<FileVersion>; 9],
    live_activation: Option<LiveActivation>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct LiveActivation {
    metadata_version: u64,
    lease_expires_at: DateTime<Utc>,
}

impl TerminalRecoveryVersion {
    /// Whether time alone can no longer make this version eligible.
    pub fn is_quiescent(&self) -> bool {
        self.live_activation.is_none()
    }

    /// After a successful inspection, an unchanged live lease needs another
    /// look at expiry. An expired lease alone cannot prove a terminal outcome.
    pub fn recheck_at(&self, inspected_at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let expiry = self.live_activation.as_ref()?.lease_expires_at;
        Some(if expiry > inspected_at {
            expiry
        } else {
            inspected_at + chrono::Duration::seconds(60)
        })
    }

    /// Only a scheduling hint for an already blocked, unchanged Root. The
    /// Actor claim rejects this gap even after the lease expires.
    pub fn blocks_root_reservation(&self, session: &Session) -> bool {
        session.kind == SessionKind::Root
            && session.created_at == self.created_at
            && self.live_activation.as_ref().is_some_and(|live| {
                has_project_revision_gap(session.metadata_version, live.metadata_version)
            })
    }

    /// A display hint only. Lease expiry alone says nothing about a pending wake.
    pub fn blocks_expired_root_reservation(&self, session: &Session, now: DateTime<Utc>) -> bool {
        self.blocks_root_reservation(session)
            && self
                .live_activation
                .as_ref()
                .is_some_and(|live| live.lease_expires_at <= now)
    }
}

pub enum TerminalRecoveryCandidate {
    Absent,
    Inspect(Option<Box<TerminalRecoveryVersion>>),
}

pub struct RecoveryCandidates {
    pub terminal: TerminalRecoveryCandidate,
    pub inbox: bool,
}

impl SessionStoreV2 {
    /// Probe only the indexed physical path. A missing or inconsistent path
    /// leaves the authoritative lookup to the existing recovery path.
    pub async fn recovery_candidates(&self, entry: &SessionIndexEntry) -> RecoveryCandidates {
        self.observe_recovery_candidates(entry)
            .await
            .unwrap_or(RecoveryCandidates {
                terminal: TerminalRecoveryCandidate::Inspect(None),
                inbox: true,
            })
    }

    async fn observe_recovery_candidates(
        &self,
        entry: &SessionIndexEntry,
    ) -> Option<RecoveryCandidates> {
        validate_session_id(&entry.id).ok()?;
        self.indexed_actor_rel_path(&entry.id, &entry.rel_path)
            .await
            .ok()??;
        let (kind, root) = Self::copy_source_identity_from_rel(&entry.id, &entry.rel_path).ok()?;
        if kind != entry.kind {
            return None;
        }
        let directory = self.abs_path_from_rel(&entry.rel_path);
        let inbox = !matches!(
            fs::symlink_metadata(directory.join("inbox")).await,
            Err(error) if error.kind() == io::ErrorKind::NotFound
        );
        let actor = directory.join(ACTOR_AUTHORITY_FILE);
        let initialized = directory.join(ACTOR_INITIALIZED_FILE);
        let has_actor = Self::regular_actor_file(&actor).await.ok()?;
        let has_marker = Self::regular_actor_file(&initialized).await.ok()?;
        // A Root without either Actor file has no fenced Run to settle or
        // resume. A Child can have a terminal Host fact without an Actor.
        let terminal = if kind == SessionKind::Root
            && !has_actor
            && !has_marker
            && Self::regular_actor_file(&directory.join(RUNTIME_SIDECAR_FILE))
                .await
                .ok()?
        {
            TerminalRecoveryCandidate::Absent
        } else {
            TerminalRecoveryCandidate::Inspect(
                self.terminal_recovery_version(entry, directory, &root, has_actor, has_marker)
                    .await
                    .map(Box::new),
            )
        };
        Some(RecoveryCandidates { terminal, inbox })
    }

    async fn terminal_recovery_version(
        &self,
        entry: &SessionIndexEntry,
        directory: PathBuf,
        root: &str,
        has_actor: bool,
        has_marker: bool,
    ) -> Option<TerminalRecoveryVersion> {
        if has_actor != has_marker {
            return None;
        }
        let (main, logs) =
            crate::v2::history_log::committed_version(&directory.join("session.json")).await?;
        let runtime = file_version(&directory.join(RUNTIME_SIDECAR_FILE)).await?;
        let path = directory.join(ACTOR_AUTHORITY_FILE);
        let actor_version = recovery_file_version(&path).await?;
        let initialized = recovery_file_version(&directory.join(ACTOR_INITIALIZED_FILE)).await?;
        if actor_version.is_some() != initialized.is_some() {
            return None;
        }
        let live_activation = if let Some(version) = actor_version {
            if version.len > MAX_ACTOR_PROBE_BYTES {
                return None;
            }
            let mut bytes = Vec::new();
            fs::File::open(&path)
                .await
                .ok()?
                .take(MAX_ACTOR_PROBE_BYTES + 1)
                .read_to_end(&mut bytes)
                .await
                .ok()?;
            let actor: ActorDirectoryEntry = serde_json::from_slice(&bytes).ok()?;
            if file_version(&path).await != Some(version) || actor.validate().is_err() {
                return None;
            }
            actor
                .activation
                .filter(|activation| activation.status.is_live())
                .map(|activation| LiveActivation {
                    metadata_version: actor.actor.observed_metadata_version,
                    lease_expires_at: activation.lease_expires_at,
                })
        } else {
            None
        };
        let presentation =
            recovery_file_version(&directory.join(session_metadata::FILE_NAME)).await?;
        let root_proof =
            recovery_file_version(&directory.join(ROOT_TOOL_AUTHORITY_PROOF_FILE)).await?;
        // Topology changes also invalidate a previously verified Child.
        let tree =
            recovery_file_version(&self.sessions_dir.join(root).join(ACTOR_TREE_REVISION_FILE))
                .await?;
        Some(TerminalRecoveryVersion {
            directory,
            created_at: entry.created_at,
            live_activation,
            files: [
                Some(main),
                logs[0],
                logs[1],
                Some(runtime),
                actor_version,
                initialized,
                presentation,
                root_proof,
                tree,
            ],
        })
    }
}

async fn recovery_file_version(path: &Path) -> Option<Option<FileVersion>> {
    match fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.is_file() => file_version(path).await.map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Some(None),
        _ => None,
    }
}

#[test]
fn live_recovery_waits_for_expiry_then_uses_bounded_retry() {
    let now = Utc::now();
    let expiry = now + chrono::Duration::minutes(5);
    let mut version = TerminalRecoveryVersion {
        directory: PathBuf::new(),
        created_at: now,
        files: [None; 9],
        live_activation: Some(LiveActivation {
            metadata_version: 1,
            lease_expires_at: expiry,
        }),
    };
    assert_eq!(version.recheck_at(now), Some(expiry));
    let retry = chrono::Duration::seconds(60);
    assert_eq!(version.recheck_at(expiry), Some(expiry + retry));
    let late = expiry + chrono::Duration::hours(1);
    assert_eq!(version.recheck_at(late), Some(late + retry));
    version.live_activation = None;
    assert_eq!(version.recheck_at(late), None);
}
