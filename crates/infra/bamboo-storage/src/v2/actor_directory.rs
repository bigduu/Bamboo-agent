//! SessionStoreV2's durable per-Session actor activation authority.
//!
//! The ordinary Session remains the identity/transcript source of truth. This
//! small sidecar is a versioned, serialized CAS record for execution attempts.
//! It is never derived from a physical worker or broker mailbox.

use bamboo_domain::io_error::not_found;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use bamboo_domain::{
    is_root_planned_update_attempt, root_planned_update_prior_projection_sha256, ActorActivation,
    ActorActivationClaim, ActorActivationFence, ActorActivationFinish, ActorActivationStatus,
    ActorAncestorObservation, ActorControlPlaneBinding, ActorDirectoryEntry, ActorDirectoryError,
    ActorDirectoryPort, ActorLogicalState, ActorPlacementRef, ActorSession, ProjectId, Session,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::fs;
use uuid::Uuid;

use super::{
    durable_atomic_write_blocking, validate_session_id, ActorTreeWriteGuard,
    RuntimeTaskTransactionReadGuard, SessionLifecycleReadGuard, SessionStoreV2, SessionWriteGuard,
};

/// Every started filesystem job keeps the same physical and in-process locks
/// alive, even when its async caller or Tokio runtime stops waiting. Field
/// order releases the locks in reverse acquisition order.
struct ActorAuthorityGuards {
    _tree: std::sync::Mutex<Option<ActorTreeWriteGuard>>,
    tree_root: std::sync::Mutex<Option<bamboo_domain::Session>>,
    tree_bumped: std::sync::atomic::AtomicBool,
    _session: SessionWriteGuard,
    _task: RuntimeTaskTransactionReadGuard,
    _lifecycle: SessionLifecycleReadGuard,
}

const ACTOR_AUTHORITY_FILE: &str = "actor-authority.json";
const ACTOR_INITIALIZED_FILE: &str = "actor-authority.initialized.json";

impl SessionStoreV2 {
    /// Observe an existing Child while the caller holds its Root's tree lock.
    /// A draft without Actor authority has no activation to count.
    pub(super) async fn child_activation_usage(
        &self,
        child_id: &str,
        root_id: &str,
        directory: &Path,
        now: DateTime<Utc>,
        include_history: bool,
    ) -> Result<(bool, u64), ActorDirectoryError> {
        let path = directory.join(ACTOR_AUTHORITY_FILE);
        let marker = directory.join(ACTOR_INITIALIZED_FILE);
        if !Self::regular_actor_file(&path).await? {
            return if Self::regular_actor_file(&marker).await? {
                Err(ActorDirectoryError::Corrupt)
            } else {
                Ok((false, 0))
            };
        }
        let raw = fs::read(&path).await.map_err(storage)?;
        let record: ActorDirectoryEntry =
            serde_json::from_slice(&raw).map_err(|_| ActorDirectoryError::Corrupt)?;
        record.validate()?;
        let live = record.activation.as_ref().is_some_and(|activation| {
            activation.status.is_live() && activation.lease_expires_at > now
        });
        if !live && !include_history {
            return Ok((false, 0));
        }
        let Some(child) = self
            .load_session_from_dir_strict_view(
                directory,
                child_id,
                bamboo_domain::SessionKind::Child,
                root_id,
                true,
            )
            .await
            .map_err(storage)?
        else {
            return if include_history {
                Err(ActorDirectoryError::Corrupt)
            } else {
                Ok((false, 0))
            };
        };
        if !Self::regular_actor_file(&marker).await? {
            return Err(ActorDirectoryError::Corrupt);
        }
        let marker = fs::read(marker).await.map_err(storage)?;
        let project = actor_project(&child).map_err(|_| ActorDirectoryError::InvalidIdentity)?;
        validate_census_witnesses(&raw, &marker, &child, project.as_ref())
            .map_err(|_| ActorDirectoryError::Corrupt)?;
        Ok((live, record.actor.current_attempt))
    }

    /// The caller retains lifecycle and the exact Child physical writer.
    pub(super) async fn steering_actor_still_stopped(
        &self,
        child: &Session,
        steering: &bamboo_domain::ChildSteeringRecord,
    ) -> io::Result<bool> {
        let directory =
            self.abs_path_from_rel(&Self::child_rel_path(&child.root_session_id, &child.id));
        let raw = fs::read(directory.join(ACTOR_AUTHORITY_FILE)).await;
        let marker = fs::read(directory.join(ACTOR_INITIALIZED_FILE)).await;
        if raw
            .as_ref()
            .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
            && marker
                .as_ref()
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
        {
            return Ok(steering.predecessor_actor.is_none());
        }
        let raw = raw?;
        let project = actor_project(child).map_err(io::Error::other)?;
        let actor = read_initialized_actor_record(&raw, &marker?, child, project.as_ref())?;
        Ok(
            match (actor.activation, steering.predecessor_actor.as_ref()) {
                (Some(active), Some(expected)) => {
                    !active.status.is_live() && active.matches_fence(expected)
                }
                (Some(active), None) => {
                    !active.status.is_live() && active.run_id == steering.predecessor_run_id
                }
                (None, None) => true,
                (None, Some(_)) => false,
            },
        )
    }
}

/// Independent evidence that an authority record was fully initialized before
/// the first claim. Losing the mutable sidecar must never restart attempt 0.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InitializedMarker {
    schema_version: u32,
    actor_id: String,
    session_created_at: DateTime<Utc>,
}

impl InitializedMarker {
    pub(super) fn matches(&self, id: &str, birth: DateTime<Utc>) -> bool {
        self.schema_version == bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION
            && self.actor_id == id
            && self.session_created_at == birth
    }
}

// Context operations use the same identity check but keep their own project,
// activation, and malformed-input policies.
pub(super) fn matching_actor_record(
    record: &[u8],
    marker: &[u8],
    session: &Session,
) -> serde_json::Result<Option<ActorDirectoryEntry>> {
    let entry: ActorDirectoryEntry = serde_json::from_slice(record)?;
    let marker: InitializedMarker = serde_json::from_slice(marker)?;
    Ok((entry.validate().is_ok()
        && entry.actor.matches_session(session)
        && marker.matches(&session.id, session.created_at))
    .then_some(entry))
}

pub(super) fn actor_project(
    session: &Session,
) -> Result<Option<ProjectId>, bamboo_domain::InvalidProjectId> {
    session.project_id_meta().map(ProjectId::parse).transpose()
}

/// Pure census validation only; never initialize, refresh or claim an Actor.
pub(super) fn validate_census_witnesses(
    record: &[u8],
    marker: &[u8],
    session: &Session,
    project: Option<&ProjectId>,
) -> io::Result<()> {
    read_initialized_actor_record(record, marker, session, project).map(|_| ())
}

pub(super) fn read_initialized_actor_record(
    record: &[u8],
    marker: &[u8],
    session: &Session,
    project: Option<&ProjectId>,
) -> io::Result<ActorDirectoryEntry> {
    let invalid = || crate::invalid_data("invalid census Actor witness");
    matching_actor_record(record, marker, session)
        .map_err(|_| invalid())?
        .filter(|record| record.actor.project_id.as_deref() == project.map(ProjectId::as_str))
        .ok_or_else(invalid)
}

/// Check both independently decoded views against the same record and
/// initialization marker. Neither view may substitute for the other.
pub(super) fn read_actor_pair(
    record: &[u8],
    marker: &[u8],
    main: &Session,
    side: &Session,
    project: Option<&ProjectId>,
) -> io::Result<ActorDirectoryEntry> {
    let entry = read_initialized_actor_record(record, marker, main, project)?;
    if main.id != side.id
        || main.created_at != side.created_at
        || !entry.actor.matches_session(side)
    {
        return Err(crate::invalid_data("invalid census Actor witness"));
    }
    Ok(entry)
}

impl SessionStoreV2 {
    /// The caller retains the canonical source Session and Actor tree locks
    /// through the Inbox commit. Read the existing authority under those locks.
    pub(super) async fn remote_peer_commit_deadline(
        &self,
        source: &Session,
        fence: &ActorActivationFence,
        placement: &ActorPlacementRef,
    ) -> Result<std::time::Instant, ActorDirectoryError> {
        if fence.actor_id != source.id
            || source.kind != bamboo_domain::SessionKind::Child
            || placement.class != bamboo_domain::ActorPlacementClass::Remote
        {
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        let dir =
            self.abs_path_from_rel(&Self::child_rel_path(&source.root_session_id, &source.id));
        let path = dir.join(ACTOR_AUTHORITY_FILE);
        let marker = dir.join(ACTOR_INITIALIZED_FILE);
        if !Self::regular_actor_file(&path).await? || !Self::regular_actor_file(&marker).await? {
            return Err(ActorDirectoryError::StaleFence);
        }
        let record = fs::read(&path).await.map_err(storage)?;
        let marker = fs::read(&marker).await.map_err(storage)?;
        let project = actor_project(source).map_err(|_| ActorDirectoryError::InvalidIdentity)?;
        let entry = read_initialized_actor_record(&record, &marker, source, project.as_ref())
            .map_err(|_| ActorDirectoryError::Corrupt)?;
        let monotonic = std::time::Instant::now();
        let now = Utc::now();
        let active = current_live(&entry, fence, now)?;
        if active.status != ActorActivationStatus::Running
            || active.placement_ref.as_ref() != Some(placement)
        {
            return Err(ActorDirectoryError::StaleFence);
        }
        let remaining = (active.lease_expires_at - now)
            .to_std()
            .map_err(|_| ActorDirectoryError::StaleFence)?;
        monotonic
            .checked_add(remaining)
            .ok_or(ActorDirectoryError::StaleFence)
    }
}

fn storage(error: io::Error) -> ActorDirectoryError {
    ActorDirectoryError::Storage(error.to_string())
}

fn checked_next(value: u64) -> Result<u64, ActorDirectoryError> {
    value
        .checked_add(1)
        .ok_or(ActorDirectoryError::CounterOverflow)
}

fn claim_entry(
    entry: &mut ActorDirectoryEntry,
    claim: &ActorActivationClaim,
) -> Result<Mutation<ActorActivation>, ActorDirectoryError> {
    validate_claim(claim)?;
    if entry.actor.state == ActorLogicalState::Retired {
        return Err(ActorDirectoryError::InvalidTransition);
    }
    if let Some(active) = entry.activation.as_ref() {
        if active.status.is_live() && active.lease_expires_at > claim.now {
            if active.run_id == claim.run_id
                && active.lease_owner == claim.lease_owner
                && active.lease_expires_at == claim.lease_expires_at
                && active.inbox_generation == claim.inbox_generation
                && active.placement_ref == claim.placement_ref
            {
                return Ok(Mutation::unchanged(active.clone()));
            }
            return Err(ActorDirectoryError::Busy);
        }
    }
    let attempt = checked_next(entry.actor.current_attempt)?;
    let lease_epoch = checked_next(
        entry
            .activation
            .as_ref()
            .map_or(0, |previous| previous.lease_epoch),
    )?;
    let activation = ActorActivation {
        schema_version: bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION,
        actor_id: entry.actor.actor_id.clone(),
        activation_id: Uuid::new_v4().to_string(),
        attempt,
        run_id: claim.run_id.clone(),
        lease_owner: claim.lease_owner.clone(),
        lease_epoch,
        lease_expires_at: claim.lease_expires_at,
        project_id: entry.actor.project_id.clone(),
        inbox_generation: claim.inbox_generation,
        placement_ref: claim.placement_ref.clone(),
        status: ActorActivationStatus::Reserved,
        checkpoint_revision: 0,
        started_at: None,
        finished_at: None,
    };
    entry.actor.current_attempt = attempt;
    entry.actor.state = ActorLogicalState::Active;
    entry.activation = Some(activation.clone());
    Ok(Mutation::changed(activation).admit_at(claim.now))
}

fn validate_claim(claim: &ActorActivationClaim) -> Result<(), ActorDirectoryError> {
    if claim.run_id.trim().is_empty()
        || claim.lease_owner.trim().is_empty()
        || claim.lease_expires_at <= claim.now
    {
        return Err(ActorDirectoryError::InvalidTransition);
    }
    Ok(())
}

pub(super) fn current_live<'a>(
    entry: &'a ActorDirectoryEntry,
    fence: &ActorActivationFence,
    now: DateTime<Utc>,
) -> Result<&'a ActorActivation, ActorDirectoryError> {
    let activation = entry
        .activation
        .as_ref()
        .ok_or(ActorDirectoryError::StaleFence)?;
    if entry.actor.state != ActorLogicalState::Active
        || !activation.status.is_live()
        || activation.lease_expires_at <= now
        || !activation.matches_fence(fence)
    {
        return Err(ActorDirectoryError::StaleFence);
    }
    Ok(activation)
}

struct Mutation<T> {
    value: T,
    changed: bool,
    terminal: bool,
    child_admission_at: Option<DateTime<Utc>>,
}

impl<T> Mutation<T> {
    fn changed(value: T) -> Self {
        Self {
            value,
            changed: true,
            terminal: false,
            child_admission_at: None,
        }
    }

    fn unchanged(value: T) -> Self {
        Self {
            value,
            changed: false,
            terminal: false,
            child_admission_at: None,
        }
    }

    fn terminal(mut self) -> Self {
        self.terminal = true;
        self
    }

    fn admit_at(mut self, now: DateTime<Utc>) -> Self {
        self.child_admission_at = Some(now);
        self
    }
}

#[path = "recovery_candidates.rs"]
mod recovery_candidates;
#[path = "root_terminal_runtime.rs"]
mod root_terminal_runtime;
#[path = "terminal_runtime.rs"]
mod terminal_runtime;
pub use recovery_candidates::{
    terminal_recovery_blocked_detail, RecoveryCandidates, TerminalRecoveryCandidate,
    TerminalRecoveryVersion,
};

// Two unseen revisions can hide a Project round trip even when the ID matches.
fn has_project_revision_gap(current: u64, observed: u64) -> bool {
    current.saturating_sub(observed) >= 2
}

fn regular_actor_entry(
    metadata: io::Result<std::fs::Metadata>,
    expected: fn(&std::fs::Metadata) -> bool,
) -> Result<bool, ActorDirectoryError> {
    match metadata {
        Ok(metadata) if expected(&metadata) => Ok(true),
        Ok(_) => Err(ActorDirectoryError::Corrupt),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(storage(error)),
    }
}

/// Keep the complete read-only lookup on one blocking worker. A cancelled
/// caller discards the result. Only the caller can act on it under its locks.
struct ActorLookup {
    home: PathBuf,
    sessions: PathBuf,
    actor_id: String,
}

// The common case is a missing children/<id>. Let the kernel walk that
// path once, refusing symlinks in *every* component. Only ENOENT proves a
// miss. A hit, malformed path, denied access or unavailable syscall still
// goes through the regular component checks. Never cache a negative result
// across scans: a different process can introduce a second physical Session.
#[cfg(any(target_os = "linux", target_os = "macos"))]
struct ChildAbsenceProbe(std::fs::File);

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl ChildAbsenceProbe {
    fn new(sessions: &Path) -> Option<Self> {
        use rustix::fs::{open, Mode, OFlags};
        // Older Darwin kernels can ignore unknown open flags. Restrict
        // this optimization to modern kernels supporting O_NOFOLLOW_ANY.
        #[cfg(target_os = "macos")]
        {
            static SUPPORTED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            if !*SUPPORTED.get_or_init(|| {
                rustix::system::uname()
                    .release()
                    .to_str()
                    .ok()
                    .and_then(|s| s.split('.').next()?.parse::<u32>().ok())
                    .is_some_and(|major| major >= 23)
            }) {
                return None;
            }
        }
        let fd = open(
            sessions,
            OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .ok()?;
        Some(Self(fd.into()))
    }

    fn missing(&self, root: &str, actor: &str) -> bool {
        use rustix::fs::{Mode, OFlags};
        let child = format!("{root}/children/{actor}");
        #[cfg(target_os = "macos")]
        let result = rustix::fs::openat(
            &self.0,
            child.as_str(),
            OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW_ANY | OFlags::NONBLOCK,
            Mode::empty(),
        );
        #[cfg(target_os = "linux")]
        let result = rustix::fs::openat2(
            &self.0,
            child.as_str(),
            OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::PATH,
            Mode::empty(),
            rustix::fs::ResolveFlags::NO_SYMLINKS,
        );
        matches!(result, Err(rustix::io::Errno::NOENT))
    }

    fn verify_directory(&self, sessions: &Path) -> Result<(), ActorDirectoryError> {
        use std::os::unix::fs::MetadataExt;
        let pinned = self.0.metadata().map_err(storage)?;
        let current = std::fs::symlink_metadata(sessions).map_err(storage)?;
        if !current.is_dir() || pinned.dev() != current.dev() || pinned.ino() != current.ino() {
            return Err(ActorDirectoryError::Corrupt);
        }
        Ok(())
    }
}

impl ActorLookup {
    fn new(store: &SessionStoreV2, actor_id: &str) -> Self {
        Self {
            home: store.bamboo_home_dir.clone(),
            sessions: store.sessions_dir.clone(),
            actor_id: actor_id.to_owned(),
        }
    }

    fn directory(path: &Path) -> Result<bool, ActorDirectoryError> {
        regular_actor_entry(std::fs::symlink_metadata(path), std::fs::Metadata::is_dir)
    }

    /// Check every component for both index hints and scan candidates.
    /// Missing entries may be stale, but a symlink is corrupt.
    fn probe(&self, rel: String) -> Result<Option<String>, ActorDirectoryError> {
        let (kind, root_id) =
            SessionStoreV2::copy_source_identity_from_rel(&self.actor_id, &rel).map_err(storage)?;
        let root = self.sessions.join(root_id);
        if !Self::directory(&self.sessions)? || !Self::directory(&root)? {
            return Ok(None);
        }
        let path = self.home.join(&rel);
        if kind == bamboo_domain::SessionKind::Child
            && (!Self::directory(&root.join("children"))? || !Self::directory(&path)?)
        {
            return Ok(None);
        }
        let main = std::fs::symlink_metadata(path.join("session.json"));
        Ok(regular_actor_entry(main, std::fs::Metadata::is_file)?.then_some(rel))
    }

    fn scan(self) -> Result<String, ActorDirectoryError> {
        if !Self::directory(&self.sessions)? {
            return Err(ActorDirectoryError::NotFound(self.actor_id));
        }
        let mut candidate = self.probe(SessionStoreV2::root_rel_path(&self.actor_id))?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let absence = ChildAbsenceProbe::new(&self.sessions);
        for root in std::fs::read_dir(&self.sessions).map_err(storage)? {
            let root = root.map_err(storage)?;
            if !root.file_type().map_err(storage)?.is_dir() {
                continue;
            }
            let Ok(root_id) = root.file_name().into_string() else {
                continue;
            };
            if validate_session_id(&root_id).is_err() {
                continue;
            }
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            if absence
                .as_ref()
                .is_some_and(|probe| probe.missing(&root_id, &self.actor_id))
            {
                continue;
            }
            let child_rel = SessionStoreV2::child_rel_path(&root_id, &self.actor_id);
            if let Some(child) = self.probe(child_rel)? {
                if candidate.replace(child).is_some() {
                    return Err(ActorDirectoryError::Corrupt);
                }
            }
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(probe) = absence {
            probe.verify_directory(&self.sessions)?;
        }
        candidate.ok_or(ActorDirectoryError::NotFound(self.actor_id))
    }
}

impl SessionStoreV2 {
    async fn regular_actor_file(path: &Path) -> Result<bool, ActorDirectoryError> {
        regular_actor_entry(fs::symlink_metadata(path).await, std::fs::Metadata::is_file)
    }

    async fn indexed_actor_rel_path(
        &self,
        actor_id: &str,
        rel: &str,
    ) -> Result<Option<String>, ActorDirectoryError> {
        let lookup = ActorLookup::new(self, actor_id);
        let rel = rel.to_owned();
        tokio::task::spawn_blocking(move || lookup.probe(rel))
            .await
            .map_err(|error| storage(io::Error::other(format!("join actor probe: {error}"))))?
    }

    async fn scan_actor_rel_path(&self, actor_id: &str) -> Result<String, ActorDirectoryError> {
        tracing::trace!(actor_id, "Scanning on-disk Actor locations");
        let lookup = ActorLookup::new(self, actor_id);
        tokio::task::spawn_blocking(move || lookup.scan())
            .await
            .map_err(|error| storage(io::Error::other(format!("join actor scan: {error}"))))?
    }

    /// Resolve every valid on-disk candidate while holding the actor's file
    /// lock. Cached and global indexes can each point to one of two physical
    /// Sessions with the same id; trusting either would split activation
    /// authority between Store instances. The scan rejects that ambiguity.
    pub(super) async fn actor_authority_location(
        &self,
        actor_id: &str,
    ) -> Result<(String, PathBuf), ActorDirectoryError> {
        validate_session_id(actor_id).map_err(storage)?;
        let rel = self.scan_actor_rel_path(actor_id).await?;
        let path = self.abs_path_from_rel(&rel).join(ACTOR_AUTHORITY_FILE);
        Ok((rel, path))
    }

    /// A Child's own Session file is insufficient authority: deleting a
    /// middle Child currently leaves its nested descendants on disk. Verify
    /// the complete parent chain, root identity, depth and Project before
    /// publishing or accepting any activation sidecar for the descendant.
    pub(super) async fn validate_actor_lineage(
        &self,
        actor: &ActorSession,
    ) -> Result<Vec<ActorAncestorObservation>, ActorDirectoryError> {
        self.validate_actor_lineage_with_record(actor, Some(actor))
            .await
    }

    pub(super) async fn validate_actor_lineage_with_record(
        &self,
        actor: &ActorSession,
        recorded: Option<&ActorSession>,
    ) -> Result<Vec<ActorAncestorObservation>, ActorDirectoryError> {
        self.validate_actor_lineage_view(actor, recorded, false)
            .await
    }

    pub(super) async fn validate_actor_control_lineage(
        &self,
        actor: &ActorSession,
    ) -> Result<Vec<ActorAncestorObservation>, ActorDirectoryError> {
        self.validate_actor_lineage_view(actor, Some(actor), true)
            .await
    }

    async fn validate_actor_lineage_view(
        &self,
        actor: &ActorSession,
        recorded: Option<&ActorSession>,
        control_only: bool,
    ) -> Result<Vec<ActorAncestorObservation>, ActorDirectoryError> {
        let own_rel = if actor.parent_actor_id.is_some() {
            Self::child_rel_path(&actor.root_actor_id, &actor.actor_id)
        } else {
            Self::root_rel_path(&actor.actor_id)
        };
        let own_kind = if actor.parent_actor_id.is_some() {
            bamboo_domain::SessionKind::Child
        } else {
            bamboo_domain::SessionKind::Root
        };
        let mut current_session = self
            .load_session_from_dir_strict_view(
                &self.abs_path_from_rel(&own_rel),
                &actor.actor_id,
                own_kind,
                &actor.root_actor_id,
                control_only,
            )
            .await
            .map_err(storage)?
            .ok_or_else(|| ActorDirectoryError::NotFound(actor.actor_id.clone()))?;
        if !actor.matches_session(&current_session) {
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        let mut current = actor.clone();
        let mut lineage = Vec::new();
        while let Some(parent_id) = current.parent_actor_id.clone() {
            let root_id = &current.root_actor_id;
            let (expected_rel, kind) = if parent_id == *root_id {
                (
                    Self::root_rel_path(&parent_id),
                    bamboo_domain::SessionKind::Root,
                )
            } else {
                (
                    Self::child_rel_path(root_id, &parent_id),
                    bamboo_domain::SessionKind::Child,
                )
            };
            let actual_rel = self.scan_actor_rel_path(&parent_id).await?;
            if actual_rel != expected_rel {
                return Err(ActorDirectoryError::InvalidIdentity);
            }
            let parent = self
                .load_session_from_dir_strict_view(
                    &self.abs_path_from_rel(&expected_rel),
                    &parent_id,
                    kind,
                    root_id,
                    control_only,
                )
                .await
                .map_err(storage)?
                .ok_or_else(|| ActorDirectoryError::NotFound(parent_id.clone()))?;
            // Missing creation proof is readable, but never permits a first
            // activation. A legacy Actor already activated before this upgrade
            // may continue only against its original complete ancestor births.
            match current_session.parent_created_at {
                Some(birth) if birth == parent.created_at => {}
                None if recorded.is_some_and(|record| {
                    record.current_attempt > 0
                        && record
                            .ancestor_observations
                            .get(lineage.len())
                            .is_some_and(|old| {
                                old.actor_id == parent.id
                                    && old.session_created_at == parent.created_at
                            })
                }) => {}
                _ => return Err(ActorDirectoryError::InvalidIdentity),
            }
            current_session = parent;
            let parent = ActorSession::from_session(&current_session)?;
            if parent.root_actor_id != *root_id
                || parent.spawn_depth.checked_add(1) != Some(current.spawn_depth)
                || parent.project_id != current.project_id
                || parent.session_created_at > current.session_created_at
            {
                return Err(ActorDirectoryError::InvalidIdentity);
            }
            lineage.push(ActorAncestorObservation {
                actor_id: parent.actor_id.clone(),
                session_created_at: parent.session_created_at,
                metadata_version: parent.observed_metadata_version,
            });
            current = parent;
        }
        if current.actor_id != actor.root_actor_id || current.spawn_depth != 0 {
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        Ok(lineage)
    }

    async fn read_or_create_actor_entry(
        &self,
        actor_id: &str,
        rel: &str,
        path: &Path,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> Result<ActorDirectoryEntry, ActorDirectoryError> {
        let (kind, root_id) =
            Self::copy_source_identity_from_rel(actor_id, rel).map_err(storage)?;
        let directory = self.abs_path_from_rel(rel);
        let session = self
            .load_session_from_dir_strict(&directory, actor_id, kind, &root_id)
            .await
            .map_err(storage)?
            .ok_or_else(|| ActorDirectoryError::NotFound(actor_id.to_string()))?;
        if session.id != actor_id {
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        let existing = if Self::regular_actor_file(path).await? {
            let raw = fs::read(path).await.map_err(storage)?;
            let entry: ActorDirectoryEntry =
                serde_json::from_slice(&raw).map_err(|_| ActorDirectoryError::Corrupt)?;
            entry.validate()?;
            if !entry.actor.matches_session(&session) {
                return Err(ActorDirectoryError::InvalidIdentity);
            }
            Some(entry)
        } else {
            None
        };
        let mut expected = ActorSession::from_session(&session)?;
        // The guarded strict load above already read this canonical Root.
        // Only a Child has ancestor births to resolve. Keep the same terminal
        // lineage checks without decoding the Root transcript a second time.
        if kind == bamboo_domain::SessionKind::Root {
            if expected.parent_actor_id.is_some()
                || expected.actor_id != expected.root_actor_id
                || expected.spawn_depth != 0
                || rel != Self::root_rel_path(actor_id)
            {
                return Err(ActorDirectoryError::InvalidIdentity);
            }
        } else {
            expected.ancestor_observations = self
                .validate_actor_lineage_with_record(
                    &expected,
                    existing.as_ref().map(|entry| &entry.actor),
                )
                .await?;
        }
        let marker_path = directory.join(ACTOR_INITIALIZED_FILE);
        let marker = match Self::regular_actor_file(&marker_path).await? {
            true => {
                let bytes = fs::read(&marker_path).await.map_err(storage)?;
                let marker: InitializedMarker =
                    serde_json::from_slice(&bytes).map_err(|_| ActorDirectoryError::Corrupt)?;
                if !marker.matches(actor_id, expected.session_created_at) {
                    return Err(ActorDirectoryError::Corrupt);
                }
                Some(marker)
            }
            false => None,
        };
        let mut entry = match existing {
            Some(entry) => {
                if marker.is_none() {
                    // Only the fully inert first publication can survive a
                    // crash before marker durability. A prior claim without
                    // independent evidence must never be silently adopted.
                    if entry.actor.current_attempt != 0
                        || entry.actor.state != ActorLogicalState::Cold
                        || entry.activation.is_some()
                    {
                        return Err(ActorDirectoryError::Corrupt);
                    }
                    self.write_actor_marker(&marker_path, &expected, guards)
                        .await?;
                }
                entry
            }
            None if marker.is_none() => {
                // The Session was durably visible before this publication. A
                // crash before the marker leaves an inert Cold actor. No claim
                // is returned until BOTH files have been durably published.
                let entry = ActorDirectoryEntry::new(expected.clone());
                self.write_actor_entry(path, &entry, guards).await?;
                self.write_actor_marker(&marker_path, &expected, guards)
                    .await?;
                entry
            }
            None => return Err(ActorDirectoryError::Corrupt),
        };
        let project_changed = entry.actor.project_id != expected.project_id;
        if kind == bamboo_domain::SessionKind::Child && project_changed {
            // Unlike a Root, a saved Child cannot be rebound to another
            // Project after its identity was first published.
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        let observed = entry.actor.observed_metadata_version;
        let current = expected.observed_metadata_version;
        if current < observed
            || entry.actor.ancestor_observations.len() != expected.ancestor_observations.len()
        {
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        let mut lineage_changed = false;
        let mut lineage_gap = false;
        for (previous, latest) in entry
            .actor
            .ancestor_observations
            .iter()
            .zip(&expected.ancestor_observations)
        {
            if previous.actor_id != latest.actor_id
                || previous.session_created_at != latest.session_created_at
                || latest.metadata_version < previous.metadata_version
            {
                return Err(ActorDirectoryError::InvalidIdentity);
            }
            let delta = latest.metadata_version - previous.metadata_version;
            lineage_changed |= delta > 0;
            lineage_gap |= delta >= 2;
        }
        if entry.actor.state == ActorLogicalState::Active
            && (project_changed || has_project_revision_gap(current, observed) || lineage_gap)
        {
            // A same-Project gap of two revisions could conceal an A→B→A
            // rebind in this Actor or any ancestor. One unseen revision
            // cannot conceal that round trip when save boundaries enforce
            // version increments for Project changes.
            return Err(ActorDirectoryError::ProjectTransitionBlocked);
        }
        if project_changed || current != observed || lineage_changed {
            entry.actor.project_id = expected.project_id;
            entry.actor.observed_metadata_version = current;
            entry.actor.ancestor_observations = expected.ancestor_observations;
            entry.revision = checked_next(entry.revision)?;
            self.write_actor_entry(path, &entry, guards).await?;
        }
        Ok(entry)
    }

    async fn write_actor_marker(
        &self,
        path: &Path,
        actor: &ActorSession,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> Result<(), ActorDirectoryError> {
        let marker = InitializedMarker {
            schema_version: bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION,
            actor_id: actor.actor_id.clone(),
            session_created_at: actor.session_created_at,
        };
        let bytes = serde_json::to_vec(&marker).map_err(|_| ActorDirectoryError::Corrupt)?;
        self.write_actor_bytes(path, bytes, guards).await
    }

    async fn write_actor_entry(
        &self,
        path: &Path,
        entry: &ActorDirectoryEntry,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> Result<(), ActorDirectoryError> {
        entry.validate()?;
        let bytes = serde_json::to_vec_pretty(entry).map_err(|_| ActorDirectoryError::Corrupt)?;
        self.write_actor_bytes(path, bytes, guards).await
    }

    async fn write_actor_bytes(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> Result<(), ActorDirectoryError> {
        self.write_actor_bytes_followed_by_runtime(path, bytes, None, guards)
            .await
    }

    async fn write_actor_bytes_followed_by_runtime(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        runtime: Option<(PathBuf, Vec<u8>)>,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> Result<(), ActorDirectoryError> {
        if !guards
            .tree_bumped
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let root = guards
                .tree_root
                .lock()
                .expect("Actor tree Root")
                .clone()
                .ok_or(ActorDirectoryError::Corrupt)?;
            self.bump_actor_tree_revision(&root)
                .await
                .map_err(storage)?;
            guards
                .tree_bumped
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let path = path.to_path_buf();
        let guards = Arc::clone(guards);
        #[cfg(test)]
        let hook = self.actor_write_hook.lock().unwrap().clone();
        #[cfg(test)]
        let transcript_hook = self.transcript_write_hook.lock().unwrap().clone();
        tokio::task::spawn_blocking(move || {
            let _guards = guards;
            durable_atomic_write_blocking(&path, &bytes, |phase| {
                #[cfg(test)]
                if let Some(hook) = &hook {
                    return hook.visit(&path, phase);
                }
                #[cfg(test)]
                if let Some(hook) = &transcript_hook {
                    hook.visit(phase)?;
                }
                let _ = phase;
                Ok(())
            })?;
            // Once authority commits, caller cancellation cannot skip the
            // corresponding old-run runtime projection. Both writes retain
            // the same physical guards in this actual filesystem job.
            if let Some((runtime, bytes)) = runtime {
                durable_atomic_write_blocking(&runtime, &bytes, |phase| {
                    #[cfg(test)]
                    if let Some(hook) = &hook {
                        return hook.visit(&runtime, phase);
                    }
                    let _ = phase;
                    Ok(())
                })?;
            }
            Ok::<_, io::Error>(())
        })
        .await
        .map_err(|error| storage(io::Error::other(format!("join actor write: {error}"))))?
        .map_err(storage)
    }

    async fn actor_transaction<T, F>(
        &self,
        actor_id: &str,
        operation: F,
    ) -> Result<T, ActorDirectoryError>
    where
        F: FnOnce(&mut ActorDirectoryEntry) -> Result<Mutation<T>, ActorDirectoryError> + Send,
        T: Send,
    {
        let (rel, path, guards) = self.lock_actor_runtime(actor_id).await?;
        let mut entry = self
            .read_or_create_actor_entry(actor_id, &rel, &path, &guards)
            .await?;
        let previous_attempt = entry.actor.current_attempt;
        let Mutation {
            value,
            changed,
            terminal,
            child_admission_at,
        } = operation(&mut entry)?;
        if changed {
            if let Some(now) = child_admission_at.filter(|_| entry.actor.spawn_depth > 0) {
                self.check_child_activation_budget(
                    &entry.actor.root_actor_id,
                    actor_id,
                    now.max(Utc::now()),
                    entry.actor.current_attempt != previous_attempt,
                )
                .await?;
            }
            entry.revision = checked_next(entry.revision)?;
            self.write_actor_entry(&path, &entry, &guards).await?;
        }
        if terminal {
            if !changed {
                // Reconfirm a prior uncertain rename without advancing the
                // logical revision, attempt, finish time or tree projection.
                self.confirm_actor_file_durable(&path, &guards).await?;
            }
            self.project_actor_terminal(&entry, &rel, &guards)
                .await
                .map_err(|error| ActorDirectoryError::RuntimeProjection(error.to_string()))?;
        }
        Ok(value)
    }

    async fn confirm_actor_file_durable(
        &self,
        path: &Path,
        guards: &Arc<ActorAuthorityGuards>,
    ) -> Result<(), ActorDirectoryError> {
        let path = path.to_path_buf();
        let retained = guards.clone();
        #[cfg(test)]
        let hook = self.actor_write_hook.lock().unwrap().clone();
        tokio::task::spawn_blocking(move || {
            let _guards = retained;
            #[cfg(windows)]
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)?;
            #[cfg(not(windows))]
            let file = std::fs::File::open(&path)?;
            file.sync_all()?;
            #[cfg(unix)]
            std::fs::File::open(
                path.parent()
                    .ok_or_else(|| io::Error::other("Actor parent missing"))?,
            )?
            .sync_all()?;
            #[cfg(test)]
            if let Some(hook) = hook {
                hook.record_reconfirmed(&path);
            }
            Ok::<_, io::Error>(())
        })
        .await
        .map_err(|error| storage(io::Error::other(error)))?
        .map_err(storage)
    }

    async fn lock_actor_session(
        &self,
        actor_id: &str,
    ) -> Result<Arc<ActorAuthorityGuards>, ActorDirectoryError> {
        // Same lock order as strict Session control-plane writes: lifecycle,
        // Task sidecar, then the exact Session maintenance/file lock. The last
        // lock spans read/CAS/durable rename, including independent processes.
        let lifecycle = self
            .lock_session_lifecycle_shared()
            .await
            .map_err(storage)?;
        let task = self
            .lock_runtime_task_sidecar_shared()
            .await
            .map_err(storage)?;
        let session = self
            .acquire_session_maintenance_lock(actor_id)
            .await
            .map_err(storage)?;
        let guards = Arc::new(ActorAuthorityGuards {
            _tree: std::sync::Mutex::new(None),
            tree_root: std::sync::Mutex::new(None),
            tree_bumped: std::sync::atomic::AtomicBool::new(false),
            _session: session,
            _task: task,
            _lifecycle: lifecycle,
        });
        Ok(guards)
    }

    async fn lock_actor_runtime(
        &self,
        actor_id: &str,
    ) -> Result<(String, PathBuf, Arc<ActorAuthorityGuards>), ActorDirectoryError> {
        let guards = self.lock_actor_session(actor_id).await?;
        let (rel, path) = self.actor_authority_location(actor_id).await?;
        let (_, root_id) = Self::copy_source_identity_from_rel(actor_id, &rel).map_err(storage)?;
        let tree = self
            .acquire_actor_tree_write_guard(&root_id)
            .await
            .map_err(storage)?;
        *guards._tree.lock().expect("Actor tree writer guard") = Some(tree);
        let root = self
            .canonical_actor_tree_root(&root_id)
            .await
            .map_err(storage)?;
        *guards.tree_root.lock().expect("Actor tree Root") = Some(root);
        Ok((rel, path, guards))
    }

    /// The caller owns lifecycle/Task exclusivity and this Root's tree guard.
    /// Cancel only already-published live descendants; never initialize an Actor.
    /// A cancelled attempt remains recorded so same-birth ancestor restoration
    /// can permit a fresh claim without ever making the old fence live again.
    pub(super) async fn cancel_descendant_activations_before_child_delete(
        &self,
        root_id: &str,
        child_id: &str,
        guards: &Arc<super::SessionDeletionGuards>,
        tree: &Arc<ActorTreeWriteGuard>,
    ) -> io::Result<()> {
        let directory = self.sessions_dir.join(root_id).join("children");
        let root_id = root_id.to_owned();
        let child_id = child_id.to_owned();
        let guards = Arc::clone(guards);
        let tree = Arc::clone(tree);
        let scan_guard = Arc::new((tree.clone(), guards.clone()));
        let replacements = super::owned_filesystem_job(&scan_guard, move || {
            let invalid =
                || crate::invalid_data("invalid descendant Actor authority during Child deletion");
            match std::fs::symlink_metadata(&directory) {
                Ok(metadata) if metadata.file_type().is_dir() => {}
                Ok(_) => return Err(invalid()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(error) => return Err(error),
            }
            let entries = std::fs::read_dir(&directory)?;
            let read = |path: &Path| -> io::Result<Option<Vec<u8>>> {
                match std::fs::symlink_metadata(path) {
                    Ok(metadata) if metadata.file_type().is_file() => std::fs::read(path).map(Some),
                    Ok(_) => Err(invalid()),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(error),
                }
            };
            let now = Utc::now();
            let mut replacements = Vec::new();
            // Preflight the complete same-Root census before changing any row.
            // The persisted ancestor list covers indirect descendants too.
            for item in entries {
                let item = item?;
                if !item.file_type()?.is_dir() || item.file_name() == child_id.as_str() {
                    continue;
                }
                let path = item.path().join(ACTOR_AUTHORITY_FILE);
                let marker = read(&item.path().join(ACTOR_INITIALIZED_FILE))?;
                let row = read(&path)?;
                let Some(row) = row else {
                    // Two absent witnesses are ordinary historical Sessions.
                    if marker.is_some() {
                        return Err(invalid());
                    }
                    continue;
                };
                let mut entry: ActorDirectoryEntry =
                    serde_json::from_slice(&row).map_err(|_| invalid())?;
                entry.validate().map_err(|_| invalid())?;
                if item.file_name() != entry.actor.actor_id.as_str()
                    || entry.actor.root_actor_id != root_id
                    || entry.actor.parent_actor_id.is_none()
                {
                    return Err(invalid());
                }
                let Some(marker) = marker else {
                    // Reuse the first-publication crash rule: an inert Cold
                    // row has never issued a fence and needs no cancellation.
                    if entry.actor.current_attempt == 0
                        && entry.actor.state == ActorLogicalState::Cold
                        && entry.activation.is_none()
                    {
                        continue;
                    }
                    return Err(invalid());
                };
                let marker: InitializedMarker =
                    serde_json::from_slice(&marker).map_err(|_| invalid())?;
                if !marker.matches(&entry.actor.actor_id, entry.actor.session_created_at) {
                    return Err(invalid());
                }
                if !entry
                    .actor
                    .ancestor_observations
                    .iter()
                    .any(|ancestor| ancestor.actor_id == child_id)
                {
                    continue;
                }
                let Some(activation) = entry
                    .activation
                    .as_mut()
                    .filter(|activation| activation.status.is_live())
                else {
                    continue;
                };
                activation.lease_epoch =
                    checked_next(activation.lease_epoch).map_err(|_| invalid())?;
                activation.status = ActorActivationStatus::Cancelled;
                activation.finished_at = Some(now);
                activation.lease_expires_at = now;
                entry.actor.state = ActorLogicalState::Cold;
                entry.revision = checked_next(entry.revision).map_err(|_| invalid())?;
                entry.validate().map_err(|_| invalid())?;
                let bytes = serde_json::to_vec_pretty(&entry).map_err(|_| invalid())?;
                replacements.push((entry.actor.actor_id, path, bytes));
            }
            replacements.sort_by(|left, right| left.0.cmp(&right.0));
            Ok(replacements)
        })
        .await?;
        // Lifecycle and tree exclusion keep the scan valid. Task-only writers
        // use the individual Session lock also needed for these cancellations.
        let sessions = self
            .acquire_session_maintenance_locks(
                replacements.iter().map(|(id, _, _)| id.as_str()).collect(),
            )
            .await?;
        let guard = Arc::new((sessions, tree, guards));
        #[cfg(test)]
        let hook = self.actor_write_hook.lock().unwrap().clone();
        super::owned_filesystem_job(&guard, move || {
            for (_, path, bytes) in replacements {
                durable_atomic_write_blocking(&path, &bytes, |phase| {
                    #[cfg(test)]
                    if let Some(hook) = &hook {
                        return hook.visit(&path, phase);
                    }
                    let _ = phase;
                    Ok(())
                })?;
            }
            Ok(())
        })
        .await
    }

    /// Retire a resident only while its exact physical activation is still
    /// the Directory owner. A delayed launcher/renewal cleanup may run after
    /// expiry and replacement; it must not retire that successor by ActorId.
    pub async fn retire_actor_if_activation(
        &self,
        fence: &ActorActivationFence,
        now: DateTime<Utc>,
    ) -> Result<bool, ActorDirectoryError> {
        self.actor_transaction(&fence.actor_id, |entry| {
            if entry.actor.state == ActorLogicalState::Retired
                || !entry
                    .activation
                    .as_ref()
                    .is_some_and(|activation| activation.matches_fence(fence))
            {
                return Ok(Mutation::unchanged(false));
            }
            if let Some(activation) = entry.activation.as_mut() {
                if activation.status.is_live() {
                    activation.lease_epoch = checked_next(activation.lease_epoch)?;
                    activation.status = ActorActivationStatus::Cancelled;
                    activation.finished_at = Some(now);
                    activation.lease_expires_at = now;
                }
            }
            entry.actor.state = ActorLogicalState::Retired;
            Ok(Mutation::changed(true))
        })
        .await
    }
}

impl SessionStoreV2 {
    /// Validate one physical generation under the Session and tree guards.
    /// Both full and control consumers need the same ownership, canonical
    /// pair, revocation and transport checks.
    async fn observe_bound_root_turn(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        inbox: &dyn bamboo_domain::SessionInboxPort,
        view: super::control_main::ProofView,
    ) -> Result<Option<(ActorDirectoryEntry, Box<Session>, bool)>, ActorDirectoryError> {
        let started = std::time::Instant::now();
        let id = &owner.fence.actor_id;
        let Some(inbox) = inbox
            .as_any()
            .and_then(|v| v.downcast_ref::<crate::FileSessionInbox>())
            .filter(|bound| bound.bound_to_root(owner, &self.sessions_dir))
        else {
            return Ok(None);
        };

        // This is a read of a specific, already running Root incarnation.
        // It cannot select, initialize or repair an Actor. Unbound lookups
        // and every actual claim still go through global identity resolution.
        validate_session_id(id).map_err(storage)?;
        let guards = self.lock_actor_session(id).await?;
        let locked = started.elapsed();
        let tree = self
            .acquire_actor_tree_write_guard(id)
            .await
            .map_err(storage)?;
        *guards._tree.lock().expect("Actor tree writer guard") = Some(tree);
        let tree_locked = started.elapsed();
        let rel = Self::root_rel_path(id);
        if self.indexed_actor_rel_path(id, &rel).await?.is_none() {
            return Err(ActorDirectoryError::NotFound(id.clone()));
        }
        let proof = self
            .root_executions
            .proof(self.sessions_dir.join(id), owner);
        let inbox = inbox.clone();
        let observed = started.elapsed();
        // Never wait behind an Inbox producer while holding the tree.
        // Cancellation leaves all guards with the blocking filesystem job.
        let keep_alive = guards.clone();
        let (pair, inbox_empty, queue_us) = tokio::task::spawn_blocking(move || {
            let queued = started.elapsed() - observed;
            let _guards = keep_alive;
            let pair = proof.validate_main(view).map_err(storage)?;
            let empty = inbox.try_empty_root_input();
            Ok::<_, ActorDirectoryError>((Box::new(pair), empty, queued.as_micros() as u64))
        })
        .await
        .map_err(|e| storage(io::Error::other(e)))??;
        let decoded = started.elapsed();

        // Reuse the strictly decoded Main. The tree check used to load the
        // entire transcript independently before checking the running owner.
        // The strict reader still validates the sidecar, placement and tool
        // proof even on the paths that must fall back to normal admission.
        let directory = self.sessions_dir.join(id);
        let canonical = bamboo_domain::future::boxed_for_debug(|| {
            self.finish_strict_view(
                &directory,
                id,
                bamboo_domain::SessionKind::Root,
                id,
                pair.main.clone_without_transcript(),
                super::StrictRuntimeSource::Disk { control_main: None },
            )
        })
        .await
        .map_err(storage)?
        .ok_or_else(|| storage(not_found("Actor tree Root is missing")))?;
        if !self
            .session_lifetime_is_live(&canonical)
            .await
            .map_err(storage)?
        {
            return Err(storage(not_found("Actor tree Root was revoked")));
        }
        drop(canonical);

        // The directory must advance a single edit or reject an ambiguous
        // gap. A prepared resident transaction needs normal read recovery.
        let result = if pair.side.metadata_version != pair.entry.actor.observed_metadata_version
            || pair
                .side
                .metadata
                .contains_key(super::resident_idle_assignment::PREPARED)
            || !super::resident_idle_assignment::views_match(&pair.main, &pair.side)
        {
            None
        } else {
            self.validate_root_tool_authority_overlay(id, &pair.main, Some(&pair.side))
                .await
                .map_err(storage)?;
            current_live(&pair.entry, &owner.fence, Utc::now())?;
            let mut session = super::overlay_runtime_sidecar(pair.main, Some(pair.side));
            session.clear_stale_root_token_budget();
            Some((pair.entry, Box::new(session), inbox_empty))
        };
        drop(guards);
        let empty = result.is_some() && inbox_empty;
        tracing::debug!(target: "bamboo.session_persistence", phase="root_inbox_observation", empty,
            actor_us=observed.as_micros() as u64, total_us=started.elapsed().as_micros() as u64,
            lock_us=locked.as_micros() as u64, tree_us=(tree_locked-locked).as_micros() as u64,
            placement_us=(observed-tree_locked).as_micros() as u64, read_us=(decoded-observed).as_micros() as u64, queue_us,
            "Root input boundary inspected");
        Ok(result)
    }
}

#[async_trait]
impl ActorDirectoryPort for SessionStoreV2 {
    fn register_root_heartbeat(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        heartbeat: std::sync::Weak<dyn bamboo_domain::RootActorHeartbeat>,
    ) -> Box<dyn Send + Sync> {
        self.root_executions.register(owner, heartbeat)
    }

    async fn service_root_heartbeat(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
    ) -> Result<(), ActorDirectoryError> {
        self.root_executions.renew_if_due(owner).await
    }

    async fn ensure_actor(
        &self,
        actor_id: &str,
    ) -> Result<ActorDirectoryEntry, ActorDirectoryError> {
        self.actor_transaction(actor_id, |entry| Ok(Mutation::unchanged(entry.clone())))
            .await
    }

    async fn inspect_actor(
        &self,
        actor_id: &str,
    ) -> Result<ActorDirectoryEntry, ActorDirectoryError> {
        self.ensure_actor(actor_id).await
    }

    async fn inspect_root_input(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        inbox: &dyn bamboo_domain::SessionInboxPort,
    ) -> Result<(ActorDirectoryEntry, bool), ActorDirectoryError> {
        if let Some((entry, _, true)) = self
            .observe_bound_root_turn(owner, inbox, super::control_main::ProofView::Fields)
            .await?
        {
            Ok((entry, true))
        } else {
            Ok((self.inspect_actor(&owner.fence.actor_id).await?, false))
        }
    }

    async fn observe_empty_root_turn(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        inbox: &dyn bamboo_domain::SessionInboxPort,
    ) -> Result<Option<(ActorDirectoryEntry, Box<Session>)>, ActorDirectoryError> {
        Ok(self
            .observe_bound_root_turn(owner, inbox, super::control_main::ProofView::Snapshot)
            .await?
            .and_then(|(entry, session, empty)| empty.then_some((entry, session))))
    }

    async fn observe_root_turn_controls(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        inbox: &dyn bamboo_domain::SessionInboxPort,
    ) -> Result<Option<(ActorDirectoryEntry, bamboo_domain::RootTurnControls)>, ActorDirectoryError>
    {
        Ok(self
            .observe_bound_root_turn(owner, inbox, super::control_main::ProofView::Fields)
            .await?
            .map(|(entry, session, empty)| {
                (entry, bamboo_domain::RootTurnControls::new(session, empty))
            }))
    }

    async fn bind_control_plane(
        &self,
        actor_id: &str,
        binding: ActorControlPlaneBinding,
    ) -> Result<ActorDirectoryEntry, ActorDirectoryError> {
        if binding
            .placement_intent
            .as_ref()
            .is_some_and(|intent| !intent.is_valid())
        {
            return Err(ActorDirectoryError::InvalidTransition);
        }
        let ActorControlPlaneBinding {
            policy_revision,
            placement_intent,
        } = binding;
        self.actor_transaction(actor_id, |entry| {
            let policy_changed = policy_revision
                .is_some_and(|revision| entry.actor.policy_revision != Some(revision));
            let placement_changed = placement_intent
                .as_ref()
                .is_some_and(|intent| entry.actor.placement_intent.as_ref() != Some(intent));
            if !policy_changed && !placement_changed {
                return Ok(Mutation::unchanged(entry.clone()));
            }
            if placement_changed && entry.actor.placement_intent.is_some() {
                return Err(ActorDirectoryError::PlacementIntentConflict);
            }
            if policy_changed
                && entry.actor.policy_revision.is_some_and(|previous| {
                    policy_revision.is_none_or(|revision| revision <= previous)
                })
            {
                return Err(ActorDirectoryError::PolicyTransitionBlocked);
            }
            if matches!(
                entry.actor.state,
                ActorLogicalState::Active | ActorLogicalState::Retired
            ) {
                return Err(if policy_changed {
                    ActorDirectoryError::PolicyTransitionBlocked
                } else {
                    ActorDirectoryError::PlacementIntentConflict
                });
            }
            if let Some(revision) = policy_revision {
                entry.actor.policy_revision = Some(revision);
            }
            if let Some(intent) = placement_intent {
                entry.actor.placement_intent = Some(intent);
            }
            let mut returned = entry.clone();
            returned.revision = checked_next(entry.revision)?;
            Ok(Mutation::changed(returned))
        })
        .await
    }

    async fn claim_activation(
        &self,
        claim: &ActorActivationClaim,
    ) -> Result<ActorActivation, ActorDirectoryError> {
        validate_claim(claim)?;
        self.actor_transaction(&claim.actor_id, |entry| claim_entry(entry, claim))
            .await
    }

    async fn claim_root_activation_observed_after(
        &self,
        claim: &ActorActivationClaim,
        expected: &Session,
        predecessor: Option<&ActorActivationFence>,
    ) -> Result<ActorActivation, ActorDirectoryError> {
        validate_claim(claim)?;
        if claim.actor_id != expected.id || expected.kind != bamboo_domain::SessionKind::Root {
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        let (rel, path, guards) = self.lock_actor_runtime(&claim.actor_id).await?;
        // Check the ORIGINAL caller under the physical mutation locks, before
        // even initializing authority. A post-claim reload cannot rebind it.
        let current = self
            .projection_target(&claim.actor_id, &rel)
            .await
            .map_err(storage)?
            .ok_or(ActorDirectoryError::InvalidIdentity)?;
        super::reject_incompatible_session_write(&current).map_err(storage)?;
        super::reject_incompatible_session_write(expected).map_err(storage)?;
        expected
            .check_conversation_generation(&current)
            .map_err(|_| ActorDirectoryError::InvalidIdentity)?;
        if !current.has_ordinary_root_authority()
            || expected.created_at != current.created_at
            || expected.authority_identity != current.authority_identity
            || !current
                .metadata_version
                .checked_sub(expected.metadata_version)
                .is_some_and(|delta| delta <= 1)
            || expected.project_id_meta() != current.project_id_meta()
            || expected.metadata.get("ticket.runtime.dispatch.v1")
                != current.metadata.get("ticket.runtime.dispatch.v1")
            || expected.parent_session_id != current.parent_session_id
            || expected.parent_created_at != current.parent_created_at
            || expected.spawn_depth != current.spawn_depth
            || (!expected.root_session_id.is_empty() && expected.root_session_id != current.id)
        {
            return Err(ActorDirectoryError::InvalidIdentity);
        }
        // Only the update path may claim a parked Root with its exact
        // completed predecessor. Fence stale ordinary callers under the
        // same lock that commits the next Actor epoch.
        if current.is_parked_for_planned_update() && predecessor.is_none() {
            return Err(ActorDirectoryError::Busy);
        }
        if bamboo_domain::is_root_compaction_lease_owner(&claim.lease_owner)
            && (matches!(
                current.last_run_status().as_deref(),
                Some("pending" | "running" | "suspended")
            ) || bamboo_domain::conversation_compaction_pending_rejection(&current).is_some())
        {
            // Preserve the preceding Actor's recovery authority when its
            // conversation still needs a live or pending Run.
            return Err(ActorDirectoryError::Busy);
        }
        let mut entry = self
            .read_or_create_actor_entry(&claim.actor_id, &rel, &path, &guards)
            .await?;
        let prior_projection = if let Some(predecessor) = predecessor {
            if !is_root_planned_update_attempt(&claim.lease_owner, predecessor)
                || root_planned_update_prior_projection_sha256(&claim.lease_owner).is_some()
            {
                return Err(ActorDirectoryError::StaleFence);
            }
            let activation = entry
                .activation
                .as_ref()
                .ok_or(ActorDirectoryError::StaleFence)?;
            let parked = current.is_parked_for_planned_update()
                && current.last_run_status().as_deref() == Some("suspended")
                && Self::root_runtime_matches_activation(&current, predecessor).map_err(storage)?;
            let original = parked
                && activation.matches_fence(predecessor)
                && activation.status == ActorActivationStatus::Succeeded;
            let same_scope = activation.lease_epoch > predecessor.lease_epoch
                && activation.checkpoint_revision == 0
                && is_root_planned_update_attempt(&activation.lease_owner, predecessor);
            let projection = if same_scope && !parked {
                Self::root_unstarted_planned_update_projection_sha256(&current, activation)
                    .map_err(storage)?
            } else {
                None
            };
            let same_unstarted_attempt = same_scope && (parked || projection.is_some());
            if !original
                && (!same_unstarted_attempt
                    || activation.status == ActorActivationStatus::Succeeded)
            {
                return Err(ActorDirectoryError::StaleFence);
            }
            if same_unstarted_attempt
                && activation.status.is_live()
                && activation.lease_expires_at > claim.now
            {
                return Err(ActorDirectoryError::Busy);
            }
            projection
        } else {
            if let Some(activation) = &entry.activation {
                if Self::root_has_unstarted_planned_update_projection(&current, activation)
                    .map_err(storage)?
                {
                    return Err(ActorDirectoryError::Busy);
                }
            }
            None
        };
        // Replacing the Actor may also be interrupted before it can save. The
        // persisted owner carries the exact, independently checked projection
        // so a later claim can still recover the same unused execution.
        let carried = prior_projection.map(|projection| ActorActivationClaim {
            lease_owner: format!("{}:{projection}", claim.lease_owner),
            ..claim.clone()
        });
        let Mutation { value, changed, .. } =
            claim_entry(&mut entry, carried.as_ref().unwrap_or(claim))?;
        if changed {
            entry.revision = checked_next(entry.revision)?;
            self.write_actor_entry(&path, &entry, &guards).await?;
        } else {
            // A readable claim after an uncertain rename is not a durable ACK.
            self.confirm_actor_file_durable(&path, &guards).await?;
        }
        Ok(value)
    }

    async fn start_activation(
        &self,
        fence: &ActorActivationFence,
        now: DateTime<Utc>,
    ) -> Result<ActorActivation, ActorDirectoryError> {
        self.actor_transaction(&fence.actor_id, |entry| {
            let status = current_live(entry, fence, now)?.status;
            let activation = entry
                .activation
                .as_mut()
                .ok_or(ActorDirectoryError::StaleFence)?;
            if status == ActorActivationStatus::Running {
                return Ok(Mutation::unchanged(activation.clone()));
            }
            activation.status = ActorActivationStatus::Running;
            activation.started_at = Some(now);
            Ok(Mutation::changed(activation.clone()))
        })
        .await
    }

    async fn renew_activation(
        &self,
        fence: &ActorActivationFence,
        now: DateTime<Utc>,
        lease_expires_at: DateTime<Utc>,
    ) -> Result<ActorActivation, ActorDirectoryError> {
        self.actor_transaction(&fence.actor_id, |entry| {
            // Renewal is the one operation that may repair an expired lease:
            // while the fence still matches the persisted activation exactly
            // and the activation stays live, no other owner could have claimed
            // (a replacement claim replaces the activation and the fence), so
            // extending the lease here cannot cancel a new owner. Any other
            // mismatch keeps the existing StaleFence rejection. This holds the
            // same actor transaction lock a replacement claim needs, so the
            // exact-fence proof and the extension are serialized against
            // takeover the same way live renewals already are.
            let activation = entry
                .activation
                .as_ref()
                .ok_or(ActorDirectoryError::StaleFence)?;
            if entry.actor.state != ActorLogicalState::Active
                || !activation.status.is_live()
                || !activation.matches_fence(fence)
            {
                return Err(ActorDirectoryError::StaleFence);
            }
            if lease_expires_at <= activation.lease_expires_at || lease_expires_at <= now {
                return Err(ActorDirectoryError::InvalidTransition);
            }
            // A renewal may have waited for the writer while its old lease
            // expired and another Child claimed the free slot. Sample the
            // clock after acquiring the tree lock before deciding to re-admit.
            let admission_at = now.max(Utc::now());
            let expired = activation.lease_expires_at <= admission_at;
            let activation = entry
                .activation
                .as_mut()
                .ok_or(ActorDirectoryError::StaleFence)?;
            activation.lease_expires_at = lease_expires_at;
            let mutation = Mutation::changed(activation.clone());
            Ok(if expired {
                mutation.admit_at(admission_at)
            } else {
                mutation
            })
        })
        .await
    }

    async fn checkpoint_activation(
        &self,
        fence: &ActorActivationFence,
        now: DateTime<Utc>,
        expected_checkpoint_revision: u64,
    ) -> Result<ActorActivation, ActorDirectoryError> {
        self.actor_transaction(&fence.actor_id, |entry| {
            let active = current_live(entry, fence, now)?;
            if active.status != ActorActivationStatus::Running {
                return Err(ActorDirectoryError::InvalidTransition);
            }
            if active.checkpoint_revision != expected_checkpoint_revision {
                return Err(ActorDirectoryError::StaleFence);
            }
            let next = checked_next(expected_checkpoint_revision)?;
            let activation = entry
                .activation
                .as_mut()
                .ok_or(ActorDirectoryError::StaleFence)?;
            activation.checkpoint_revision = next;
            Ok(Mutation::changed(activation.clone()))
        })
        .await
    }

    async fn finish_activation(
        &self,
        fence: &ActorActivationFence,
        now: DateTime<Utc>,
        outcome: ActorActivationFinish,
    ) -> Result<ActorActivation, ActorDirectoryError> {
        self.actor_transaction(&fence.actor_id, |entry| {
            let terminal_status = match outcome {
                ActorActivationFinish::Succeeded => ActorActivationStatus::Succeeded,
                ActorActivationFinish::Failed => ActorActivationStatus::Failed,
                ActorActivationFinish::Cancelled => ActorActivationStatus::Cancelled,
            };
            if let Some(activation) = entry.activation.as_ref() {
                if !activation.status.is_live()
                    && activation.matches_fence(fence)
                    && activation.status == terminal_status
                {
                    return Ok(Mutation::unchanged(activation.clone()).terminal());
                }
            }
            let current_status = current_live(entry, fence, now)?.status;
            if outcome == ActorActivationFinish::Succeeded
                && current_status != ActorActivationStatus::Running
            {
                return Err(ActorDirectoryError::InvalidTransition);
            }
            let activation = entry
                .activation
                .as_mut()
                .ok_or(ActorDirectoryError::StaleFence)?;
            activation.status = terminal_status;
            activation.finished_at = Some(now);
            entry.actor.state = if outcome == ActorActivationFinish::Failed {
                ActorLogicalState::Failed
            } else {
                ActorLogicalState::Cold
            };
            Ok(Mutation::changed(activation.clone()).terminal())
        })
        .await
    }

    async fn finish_root_activation_observed(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        now: DateTime<Utc>,
        outcome: ActorActivationFinish,
        publish: Option<bamboo_domain::storage::RootActorRuntimePublisher>,
    ) -> Result<ActorActivation, ActorDirectoryError> {
        self.finish_root_activation_impl(owner, now, outcome, publish.as_ref(), false)
            .await
    }

    async fn finish_rejected_root_admission(
        &self,
        owner: &bamboo_domain::RootActorRuntimeWrite,
        now: DateTime<Utc>,
        publish: Option<bamboo_domain::storage::RootActorRuntimePublisher>,
    ) -> Result<ActorActivation, ActorDirectoryError> {
        self.finish_root_activation_impl(
            owner,
            now,
            ActorActivationFinish::Cancelled,
            publish.as_ref(),
            true,
        )
        .await
    }

    async fn retire_actor(
        &self,
        actor_id: &str,
        now: DateTime<Utc>,
    ) -> Result<ActorDirectoryEntry, ActorDirectoryError> {
        self.actor_transaction(actor_id, |entry| {
            if entry.actor.state == ActorLogicalState::Retired {
                return Ok(Mutation::unchanged(entry.clone()));
            }
            if let Some(activation) = entry.activation.as_mut() {
                if activation.status.is_live() {
                    activation.lease_epoch = checked_next(activation.lease_epoch)?;
                    activation.status = ActorActivationStatus::Cancelled;
                    activation.finished_at = Some(now);
                    activation.lease_expires_at = now;
                }
            }
            entry.actor.state = ActorLogicalState::Retired;
            // The returned snapshot reflects the new persisted revision.
            let mut returned = entry.clone();
            returned.revision = checked_next(entry.revision)?;
            Ok(Mutation::changed(returned))
        })
        .await
    }

    async fn validate_fence(
        &self,
        fence: &ActorActivationFence,
        now: DateTime<Utc>,
    ) -> Result<(), ActorDirectoryError> {
        self.actor_transaction(&fence.actor_id, |entry| {
            current_live(entry, fence, now)?;
            Ok(Mutation::unchanged(()))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bamboo_domain::{
        record_permission_audit, resolve_permission_mode, ActorControlPlaneBinding,
        ActorDirectoryPort, ActorPlacementClass, ActorPlacementIntent, ActorPlacementRef,
        PermissionAuditSeed, PermissionMode, Session, SessionPermissionMode, Storage,
    };
    use chrono::{Duration, Utc};

    use super::*;

    fn claim(
        actor_id: &str,
        run_id: &str,
        owner: &str,
        now: DateTime<Utc>,
    ) -> ActorActivationClaim {
        ActorActivationClaim {
            actor_id: actor_id.into(),
            run_id: run_id.into(),
            lease_owner: owner.into(),
            lease_expires_at: now + Duration::minutes(5),
            inbox_generation: 7,
            placement_ref: Some(ActorPlacementRef {
                class: ActorPlacementClass::Local,
                lease_id: "local-lease".into(),
                slot_epoch: None,
            }),
            now,
        }
    }

    fn stamp_policy(session: &mut Session, policy_revision: u64) {
        record_permission_audit(
            &mut session.metadata,
            &PermissionAuditSeed::bamboo_runtime(
                policy_revision,
                resolve_permission_mode(SessionPermissionMode::Default, PermissionMode::Default),
            ),
            None,
        )
        .unwrap();
    }

    #[tokio::test]
    async fn host_policy_and_intent_survive_reassignment_and_physical_replacement(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut root = Session::new("actor-control-plane", "model");
        stamp_policy(&mut root, 7);
        store.save_session(&root).await?;
        let cold = store.ensure_actor(&root.id).await?;
        // Even a complete saved audit is not by itself proof that its revision
        // came from the Host's effective configuration.
        assert_eq!(cold.actor.policy_revision, None);
        assert_eq!(cold.actor.placement_intent, None);

        let intent = ActorPlacementIntent::Pool {
            pool_id: "workers".into(),
        };
        let binding = ActorControlPlaneBinding {
            policy_revision: Some(7),
            placement_intent: Some(intent.clone()),
        };
        let bound = store.bind_control_plane(&root.id, binding.clone()).await?;
        assert_eq!(bound.actor.policy_revision, Some(7));
        assert_eq!(bound.actor.placement_intent, Some(intent.clone()));
        assert_eq!(
            store.bind_control_plane(&root.id, binding).await?.revision,
            bound.revision
        );
        let now = Utc::now();
        let activation = store
            .claim_activation(&claim(&root.id, "run-1", "host-a", now))
            .await?;
        assert_eq!(
            activation.placement_ref.as_ref().unwrap().class,
            ActorPlacementClass::Local
        );
        assert_eq!(
            store.inspect_actor(&root.id).await?.actor.placement_intent,
            Some(intent.clone())
        );
        store.start_activation(&activation.fence(), now).await?;
        store
            .finish_activation(
                &activation.fence(),
                now + Duration::seconds(1),
                ActorActivationFinish::Succeeded,
            )
            .await?;

        root.set_project_id_meta("another-project");
        root.metadata_version += 1;
        store.save_runtime_state(&root).await?;
        let reopened = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let after = reopened.inspect_actor(&root.id).await?;
        assert_eq!(after.actor.project_id.as_deref(), Some("another-project"));
        assert_eq!(after.actor.policy_revision, Some(7));
        assert_eq!(after.actor.placement_intent, Some(intent));
        let sidecar = home
            .path()
            .join("sessions/actor-control-plane/actor-authority.json");
        let before_conflict = fs::read(&sidecar).await?;
        assert_eq!(
            reopened
                .bind_control_plane(
                    &root.id,
                    ActorControlPlaneBinding {
                        policy_revision: None,
                        placement_intent: Some(ActorPlacementIntent::Local),
                    }
                )
                .await
                .unwrap_err(),
            ActorDirectoryError::PlacementIntentConflict
        );
        assert_eq!(fs::read(&sidecar).await?, before_conflict);
        let advanced = reopened
            .bind_control_plane(
                &root.id,
                ActorControlPlaneBinding {
                    policy_revision: Some(8),
                    placement_intent: None,
                },
            )
            .await?;
        assert_eq!(advanced.actor.policy_revision, Some(8));
        assert_eq!(
            advanced.actor.placement_intent,
            after.actor.placement_intent
        );
        Ok(())
    }

    #[tokio::test]
    async fn only_host_binding_sets_policy_and_live_or_regressive_changes_are_rejected(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut root = Session::new("policy-refresh", "model");
        stamp_policy(&mut root, 99);
        root.metadata.insert(
            "placement".into(),
            r#"{"kind":"remote","host":"other"}"#.into(),
        );
        store.save_session(&root).await?;
        assert_eq!(
            store.ensure_actor(&root.id).await?.actor.policy_revision,
            None
        );
        assert_eq!(
            store.inspect_actor(&root.id).await?.actor.placement_intent,
            None
        );

        let now = Utc::now();
        let active = store
            .claim_activation(&claim(&root.id, "run", "host", now))
            .await?;
        let sidecar = home
            .path()
            .join("sessions/policy-refresh/actor-authority.json");
        let before_conflict = fs::read(&sidecar).await?;
        assert_eq!(
            store.inspect_actor(&root.id).await?.actor.policy_revision,
            None
        );
        assert_eq!(
            store
                .bind_control_plane(
                    &root.id,
                    ActorControlPlaneBinding {
                        policy_revision: Some(4),
                        placement_intent: None,
                    }
                )
                .await
                .unwrap_err(),
            ActorDirectoryError::PolicyTransitionBlocked
        );
        assert_eq!(fs::read(&sidecar).await?, before_conflict);
        store.validate_fence(&active.fence(), now).await?;
        store.start_activation(&active.fence(), now).await?;
        store
            .finish_activation(
                &active.fence(),
                now + Duration::seconds(1),
                ActorActivationFinish::Succeeded,
            )
            .await?;
        let bound = store
            .bind_control_plane(
                &root.id,
                ActorControlPlaneBinding {
                    policy_revision: Some(4),
                    placement_intent: None,
                },
            )
            .await?;
        assert_eq!(bound.actor.policy_revision, Some(4));
        assert_eq!(bound.actor.placement_intent, None);

        stamp_policy(&mut root, 1000);
        store.save_runtime_state(&root).await?;
        assert_eq!(
            store.inspect_actor(&root.id).await?.actor.policy_revision,
            Some(4)
        );
        let before_conflict = fs::read(&sidecar).await?;
        assert_eq!(
            store
                .bind_control_plane(
                    &root.id,
                    ActorControlPlaneBinding {
                        policy_revision: Some(3),
                        placement_intent: None,
                    }
                )
                .await
                .unwrap_err(),
            ActorDirectoryError::PolicyTransitionBlocked
        );
        assert_eq!(fs::read(&sidecar).await?, before_conflict);
        Ok(())
    }

    #[tokio::test]
    async fn persisted_session_precedes_claim_and_attempt_survives_restart(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let now = Utc::now();
        assert_eq!(
            store
                .claim_activation(&claim("actor-root", "run-1", "host-a", now))
                .await
                .unwrap_err(),
            ActorDirectoryError::NotFound("actor-root".into())
        );
        assert!(!home.path().join("sessions/actor-root").exists());

        let root = Session::new("actor-root", "model");
        store.save_session(&root).await?;
        let cold = store.ensure_actor("actor-root").await?;
        assert_eq!(cold.actor.actor_id, root.id);
        assert_eq!(cold.actor.root_actor_id, root.id);
        assert_eq!(cold.actor.current_attempt, 0);
        assert!(home
            .path()
            .join("sessions/actor-root/actor-authority.json")
            .is_file());

        let first = store
            .claim_activation(&claim("actor-root", "run-1", "host-a", now))
            .await?;
        assert_eq!(first.attempt, 1);
        assert_eq!(first.lease_epoch, 1);
        assert_eq!(first.status, ActorActivationStatus::Reserved);
        assert_eq!(
            store
                .claim_activation(&claim("actor-root", "run-1", "host-a", now))
                .await?,
            first
        );
        assert_eq!(
            store
                .claim_activation(&claim("actor-root", "other-run", "host-b", now))
                .await
                .unwrap_err(),
            ActorDirectoryError::Busy
        );
        assert_eq!(
            store
                .finish_activation(
                    &first.fence(),
                    now + Duration::seconds(1),
                    ActorActivationFinish::Succeeded,
                )
                .await
                .unwrap_err(),
            ActorDirectoryError::InvalidTransition
        );
        let reopened = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let recovered = reopened.inspect_actor("actor-root").await?;
        assert_eq!(recovered.activation.as_ref(), Some(&first));

        let started = reopened
            .start_activation(&first.fence(), now + Duration::seconds(1))
            .await?;
        assert_eq!(started.status, ActorActivationStatus::Running);
        let renewed = reopened
            .renew_activation(
                &first.fence(),
                now + Duration::seconds(2),
                first.lease_expires_at + Duration::minutes(1),
            )
            .await?;
        assert_eq!(renewed.fence(), first.fence());
        assert!(renewed.lease_expires_at > first.lease_expires_at);
        let checkpoint = reopened
            .checkpoint_activation(&first.fence(), now + Duration::seconds(2), 0)
            .await?;
        assert_eq!(checkpoint.checkpoint_revision, 1);
        assert_eq!(
            reopened
                .checkpoint_activation(&first.fence(), now + Duration::seconds(3), 0)
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );
        reopened
            .finish_activation(
                &first.fence(),
                now + Duration::seconds(4),
                ActorActivationFinish::Succeeded,
            )
            .await?;
        assert_eq!(
            reopened
                .validate_fence(&first.fence(), now + Duration::seconds(5))
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );

        let retried = reopened
            .claim_activation(&claim(
                "actor-root",
                "run-2",
                "host-b",
                now + Duration::seconds(6),
            ))
            .await?;
        assert_eq!(retried.actor_id, first.actor_id);
        assert_eq!(retried.attempt, 2);
        assert_eq!(retried.lease_epoch, 2);
        assert_ne!(retried.activation_id, first.activation_id);
        assert_eq!(
            reopened
                .start_activation(&first.fence(), now + Duration::seconds(7))
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );
        Ok(())
    }

    #[tokio::test]
    async fn independent_stores_serialize_competing_owners(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let first = Arc::new(SessionStoreV2::new(home.path().to_path_buf()).await?);
        first
            .save_session(&Session::new("contended", "model"))
            .await?;
        let second = Arc::new(SessionStoreV2::new(home.path().to_path_buf()).await?);
        let now = Utc::now();
        let a = claim("contended", "run-a", "host-a", now);
        let b = claim("contended", "run-b", "host-b", now);
        let (left, right) = tokio::join!(first.claim_activation(&a), second.claim_activation(&b));
        let winners = usize::from(left.is_ok()) + usize::from(right.is_ok());
        assert_eq!(winners, 1);
        assert!(
            matches!(left, Err(ActorDirectoryError::Busy))
                || matches!(right, Err(ActorDirectoryError::Busy))
        );
        let recovered = second.inspect_actor("contended").await?;
        assert_eq!(recovered.actor.current_attempt, 1);
        assert_eq!(
            recovered.activation.unwrap().status,
            ActorActivationStatus::Reserved
        );
        Ok(())
    }

    #[tokio::test]
    async fn expired_owner_cannot_checkpoint_or_finish_new_attempt(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        store
            .save_session(&Session::new("expired", "model"))
            .await?;
        let now = Utc::now();
        let old = store
            .claim_activation(&claim("expired", "run-old", "host-old", now))
            .await?;
        let after_expiry = now + Duration::minutes(6);
        let next = store
            .claim_activation(&claim("expired", "run-next", "host-next", after_expiry))
            .await?;
        assert_eq!(next.attempt, old.attempt + 1);
        assert_eq!(next.lease_epoch, old.lease_epoch + 1);
        assert_eq!(
            store
                .finish_activation(&old.fence(), after_expiry, ActorActivationFinish::Failed)
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );
        assert_eq!(
            store
                .checkpoint_activation(&old.fence(), after_expiry, 0)
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );
        assert_eq!(
            store
                .validate_fence(&old.fence(), after_expiry)
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );
        Ok(())
    }

    #[tokio::test]
    async fn renewal_repairs_expired_lease_without_takeover(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        store
            .save_session(&Session::new("lapsed-renewal", "model"))
            .await?;
        let now = Utc::now();
        let claimed = store
            .claim_activation(&claim("lapsed-renewal", "run-lapsed", "host-lapsed", now))
            .await?;
        store.start_activation(&claimed.fence(), now).await?;
        // The lease has lapsed (busy host, slow durable write) but no other
        // owner claimed the activation: the persisted activation still matches
        // the fence exactly and stays live, so renewal must repair it instead
        // of killing the in-flight turn.
        let after_expiry = claimed.lease_expires_at + Duration::minutes(6);
        let repaired = store
            .renew_activation(
                &claimed.fence(),
                after_expiry,
                after_expiry + Duration::minutes(5),
            )
            .await?;
        assert_eq!(repaired.fence(), claimed.fence());
        assert!(repaired.lease_expires_at > claimed.lease_expires_at);
        // With the lease repaired the owner can checkpoint and finish again.
        let checkpoint = store
            .checkpoint_activation(&claimed.fence(), after_expiry, 0)
            .await?;
        assert_eq!(checkpoint.checkpoint_revision, 1);
        store
            .finish_activation(
                &claimed.fence(),
                after_expiry + Duration::seconds(1),
                ActorActivationFinish::Succeeded,
            )
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn renewal_after_takeover_or_finish_still_rejects_old_fence(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        store
            .save_session(&Session::new("takeover-renewal", "model"))
            .await?;
        let now = Utc::now();
        let old = store
            .claim_activation(&claim("takeover-renewal", "run-old", "host-old", now))
            .await?;
        store.start_activation(&old.fence(), now).await?;
        // A replacement claim after expiry replaces the activation entirely;
        // the old fence must never extend the new owner's lease.
        let after_expiry = old.lease_expires_at + Duration::minutes(6);
        let replacement = store
            .claim_activation(&claim(
                "takeover-renewal",
                "run-new",
                "host-new",
                after_expiry,
            ))
            .await?;
        assert_eq!(
            store
                .renew_activation(
                    &old.fence(),
                    after_expiry,
                    after_expiry + Duration::minutes(5),
                )
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );
        // A finished activation is equally closed to renewal by its old fence.
        store
            .start_activation(&replacement.fence(), after_expiry)
            .await?;
        store
            .finish_activation(
                &replacement.fence(),
                after_expiry + Duration::seconds(1),
                ActorActivationFinish::Succeeded,
            )
            .await?;
        assert_eq!(
            store
                .renew_activation(
                    &replacement.fence(),
                    after_expiry + Duration::seconds(2),
                    after_expiry + Duration::minutes(5),
                )
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );
        Ok(())
    }

    #[tokio::test]
    async fn delayed_resident_cleanup_cannot_retire_replacement_activation(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let old_store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        old_store
            .save_session(&Session::new("resident-replacement", "model"))
            .await?;
        let now = Utc::now();
        let old = old_store
            .claim_activation(&claim("resident-replacement", "old", "old-host", now))
            .await?;
        old_store.start_activation(&old.fence(), now).await?;

        let replacement_store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let after_expiry = now + Duration::minutes(6);
        let replacement = replacement_store
            .claim_activation(&claim(
                "resident-replacement",
                "replacement",
                "new-host",
                after_expiry,
            ))
            .await?;
        replacement_store
            .start_activation(&replacement.fence(), after_expiry)
            .await?;

        assert!(
            !old_store
                .retire_actor_if_activation(&old.fence(), after_expiry)
                .await?
        );
        let current = old_store.inspect_actor("resident-replacement").await?;
        assert_eq!(current.actor.state, ActorLogicalState::Active);
        assert_eq!(current.activation.unwrap().fence(), replacement.fence());
        replacement_store
            .validate_fence(&replacement.fence(), after_expiry)
            .await?;

        assert!(
            old_store
                .retire_actor_if_activation(&replacement.fence(), after_expiry)
                .await?
        );
        let retired = replacement_store
            .inspect_actor("resident-replacement")
            .await?;
        assert_eq!(retired.actor.state, ActorLogicalState::Retired);
        assert_eq!(
            retired.activation.unwrap().status,
            ActorActivationStatus::Cancelled
        );
        Ok(())
    }

    #[tokio::test]
    async fn retirement_fences_owner_and_preserves_identity(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let root = Session::new("tree-root", "model");
        let child = Session::new_child_of("tree-child", &root, "model", "Child");
        store.save_session(&root).await?;
        store.save_session(&child).await?;
        let now = Utc::now();
        let active = store
            .claim_activation(&claim("tree-child", "child-run", "host-a", now))
            .await?;
        let retired = store
            .retire_actor("tree-child", now + Duration::seconds(1))
            .await?;
        assert_eq!(retired.actor.actor_id, child.id);
        assert_eq!(
            retired.actor.parent_actor_id.as_deref(),
            Some(root.id.as_str())
        );
        assert_eq!(retired.actor.root_actor_id, root.id);
        assert_eq!(retired.actor.state, ActorLogicalState::Retired);
        assert_eq!(
            retired.activation.as_ref().unwrap().status,
            ActorActivationStatus::Cancelled
        );
        assert_eq!(
            store
                .validate_fence(&active.fence(), now + Duration::seconds(1))
                .await
                .unwrap_err(),
            ActorDirectoryError::StaleFence
        );
        assert_eq!(
            store
                .claim_activation(&claim(
                    "tree-child",
                    "later",
                    "host-b",
                    now + Duration::seconds(2)
                ))
                .await
                .unwrap_err(),
            ActorDirectoryError::InvalidTransition
        );
        let reopened = SessionStoreV2::new(home.path().to_path_buf()).await?;
        assert_eq!(reopened.inspect_actor("tree-child").await?, retired);
        assert!(reopened.load_session("tree-child").await?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn corrupt_or_mismatched_authority_fails_closed_without_repair(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        store
            .save_session(&Session::new("damaged", "model"))
            .await?;
        let entry = store.ensure_actor("damaged").await?;
        let path = home.path().join("sessions/damaged/actor-authority.json");

        fs::write(&path, b"{invalid").await?;
        assert_eq!(
            store.inspect_actor("damaged").await.unwrap_err(),
            ActorDirectoryError::Corrupt
        );
        assert_eq!(fs::read(&path).await?, b"{invalid");

        let mut wrong_version = entry.clone();
        wrong_version.schema_version += 1;
        fs::write(&path, serde_json::to_vec(&wrong_version)?).await?;
        assert_eq!(
            store.inspect_actor("damaged").await.unwrap_err(),
            ActorDirectoryError::Corrupt
        );

        let mut wrong_identity = entry;
        wrong_identity.actor.session_created_at += Duration::seconds(1);
        fs::write(&path, serde_json::to_vec(&wrong_identity)?).await?;
        assert_eq!(
            store.inspect_actor("damaged").await.unwrap_err(),
            ActorDirectoryError::InvalidIdentity
        );
        assert_eq!(
            store
                .claim_activation(&claim("damaged", "run", "host", Utc::now()))
                .await
                .unwrap_err(),
            ActorDirectoryError::InvalidIdentity
        );
        Ok(())
    }

    #[tokio::test]
    async fn store_opened_before_creation_discovers_root_and_child_from_durable_files(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let writer = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let stale_reader = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let root = Session::new("late-root", "model");
        let child = Session::new_child_of("late-child", &root, "model", "Child");
        writer.save_session(&root).await?;
        writer.save_session(&child).await?;
        assert!(stale_reader.get_index_entry("late-child").await.is_none());
        assert_eq!(
            stale_reader.ensure_actor("late-root").await?.actor.actor_id,
            root.id
        );
        assert_eq!(
            stale_reader
                .ensure_actor("late-child")
                .await?
                .actor
                .parent_actor_id,
            Some(root.id.clone())
        );

        // Simulate a crash after a new Session's files became durable but
        // before the global rebuildable index was published.
        let orphan = Session::new_child_of("late-orphan", &root, "model", "Orphan");
        writer.save_session(&orphan).await?;
        writer
            .update_index_entry(&orphan.id, None, |row| {
                *row = None;
                Ok(())
            })
            .await?;
        assert_eq!(
            stale_reader.ensure_actor(&orphan.id).await?.actor.actor_id,
            orphan.id
        );
        let activation = stale_reader
            .claim_activation(&claim(&orphan.id, "run", "host", Utc::now()))
            .await?;
        assert_eq!(activation.attempt, 1);
        Ok(())
    }

    #[tokio::test]
    async fn orphaned_nested_child_cannot_publish_activation_authority(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let root = Session::new("lineage-root", "model");
        let child = Session::new_child_of("lineage-child", &root, "model", "Child");
        let grandchild = Session::new_child_of("lineage-grandchild", &child, "model", "Grandchild");
        store.save_session(&root).await?;
        store.save_session(&child).await?;
        store.save_session(&grandchild).await?;

        assert!(store.delete_session(&child.id).await?);
        assert!(store.load_session(&child.id).await?.is_none());
        assert!(store.load_session(&grandchild.id).await?.is_some());
        assert_eq!(
            store
                .claim_activation(&claim(&grandchild.id, "run", "host", Utc::now()))
                .await
                .unwrap_err(),
            ActorDirectoryError::NotFound(child.id.clone())
        );
        assert!(!home
            .path()
            .join("sessions/lineage-root/children/lineage-grandchild/actor-authority.json")
            .exists());
        Ok(())
    }

    fn assert_rescan_after_child_rename_and_recreation() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let sessions = home.path().join("sessions");
        let root = sessions.join("active");
        let children = sessions.join("other/children");
        let child = children.join("active");
        std::fs::create_dir_all(&root)?;
        std::fs::write(root.join("session.json"), b"{}")?;
        std::fs::create_dir_all(&children)?;
        let scan = || {
            ActorLookup {
                home: home.path().to_owned(),
                sessions: sessions.clone(),
                actor_id: "active".into(),
            }
            .scan()
        };
        let staged = home.path().join("staged");
        std::fs::create_dir(&staged)?;
        std::fs::write(staged.join("session.json"), b"{}")?;
        assert_eq!(scan().unwrap(), "sessions/active");
        std::fs::rename(&staged, &child)?;
        assert_eq!(scan(), Err(ActorDirectoryError::Corrupt));
        std::fs::rename(&child, &staged)?;
        assert_eq!(scan().unwrap(), "sessions/active");
        std::fs::create_dir(&child)?;
        assert_eq!(scan().unwrap(), "sessions/active");
        std::fs::write(child.join("session.json"), b"{}")?;
        assert_eq!(scan(), Err(ActorDirectoryError::Corrupt));
        std::fs::remove_file(root.join("session.json"))?;
        assert_eq!(scan().unwrap(), "sessions/other/children/active");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn actor_location_does_not_treat_dangling_or_empty_symlinks_as_absence() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let home = tempfile::tempdir()?;
        let sessions = home.path().join("sessions");
        let children = sessions.join("other/children");
        let target = home.path().join("target");
        std::fs::create_dir_all(sessions.join("active"))?;
        std::fs::write(sessions.join("active/session.json"), b"{}")?;
        std::fs::create_dir_all(sessions.join("other"))?;
        let scan = || {
            ActorLookup {
                home: home.path().to_owned(),
                sessions: sessions.clone(),
                actor_id: "active".into(),
            }
            .scan()
        };
        assert_eq!(scan().unwrap(), "sessions/active");
        symlink(&target, &children)?;
        assert_eq!(scan(), Err(ActorDirectoryError::Corrupt));
        std::fs::create_dir(&target)?;
        assert_eq!(scan(), Err(ActorDirectoryError::Corrupt));
        std::fs::remove_file(&children)?;
        std::fs::create_dir(&children)?;
        symlink(target.join("missing"), children.join("active"))?;
        assert_eq!(scan(), Err(ActorDirectoryError::Corrupt));
        std::fs::remove_file(children.join("active"))?;
        std::fs::create_dir(children.join("active"))?;
        symlink(target.join("missing"), children.join("active/session.json"))?;
        assert_eq!(scan(), Err(ActorDirectoryError::Corrupt));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn actor_location_rejects_replaced_sessions_directory() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let sessions = home.path().join("sessions");
        let old = home.path().join("old");
        std::fs::create_dir(&old)?;
        std::os::unix::fs::symlink(&old, &sessions)?;
        let lookup = ActorLookup {
            home: home.path().to_owned(),
            sessions: sessions.clone(),
            actor_id: "active".into(),
        };
        assert_eq!(lookup.scan(), Err(ActorDirectoryError::Corrupt));

        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            std::fs::remove_file(&sessions)?;
            std::fs::rename(&old, &sessions)?;
            if let Some(probe) = ChildAbsenceProbe::new(&sessions) {
                probe.verify_directory(&sessions).unwrap();
                std::fs::rename(&sessions, &old)?;
                std::fs::create_dir(&sessions)?;
                assert_eq!(
                    probe.verify_directory(&sessions),
                    Err(ActorDirectoryError::Corrupt)
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_physical_actor_id_fails_closed_across_stale_stores(
    ) -> Result<(), Box<dyn std::error::Error>> {
        // Exercise the physical lookup directly before repeating the collision
        // through two independently indexed stores.
        assert_rescan_after_child_rename_and_recreation()?;
        let home = tempfile::tempdir()?;
        let first = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let origin = Session::new("origin", "model");
        let child = Session::new_child_of("same", &origin, "model", "Child");
        first.save_session(&origin).await?;
        first.save_session(&child).await?;
        let stale = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let child_rel = "sessions/origin/children/same";
        assert_eq!(
            stale.actor_authority_location(&origin.id).await?.0,
            "sessions/origin"
        );
        assert_eq!(
            stale.actor_authority_location(&child.id).await?.0,
            child_rel
        );
        first.save_session(&Session::new("same", "model")).await?;
        // The stale store's hint still resolves. It cannot prove uniqueness.
        assert_eq!(
            stale
                .indexed_actor_rel_path(&child.id, child_rel)
                .await?
                .as_deref(),
            Some(child_rel)
        );

        for store in [&first, &stale] {
            assert_eq!(
                store
                    .claim_activation(&claim("same", "run", "host", Utc::now()))
                    .await
                    .unwrap_err(),
                ActorDirectoryError::Corrupt
            );
        }
        assert!(!home
            .path()
            .join("sessions/origin/children/same/actor-authority.json")
            .exists());
        assert!(!home
            .path()
            .join("sessions/same/actor-authority.json")
            .exists());

        // A malformed competing path must not silently select the valid Root.
        let path = home.path().join(child_rel);
        let main = path.join("session.json");
        fs::remove_file(&main).await?;
        assert_eq!(
            stale.indexed_actor_rel_path(&child.id, child_rel).await?,
            None
        );
        assert_eq!(
            stale.actor_authority_location(&child.id).await?.0,
            "sessions/same"
        );
        let assert_corrupt = async || {
            assert_eq!(
                stale
                    .indexed_actor_rel_path(&child.id, child_rel)
                    .await
                    .unwrap_err(),
                ActorDirectoryError::Corrupt
            );
            assert_eq!(
                stale.actor_authority_location(&child.id).await.unwrap_err(),
                ActorDirectoryError::Corrupt
            );
        };
        fs::create_dir(&main).await?;
        assert_corrupt().await;
        fs::remove_dir_all(&path).await?;
        fs::write(&path, b"invalid").await?;
        assert_corrupt().await;
        Ok(())
    }

    #[tokio::test]
    async fn child_project_must_match_its_current_parent() -> Result<(), Box<dyn std::error::Error>>
    {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut root = Session::new("project-lineage-root", "model");
        root.set_project_id_meta("project-a");
        let mut child = Session::new_child_of("project-lineage-child", &root, "model", "Child");
        child.set_project_id_meta("project-b");
        store.save_session(&root).await?;
        store.save_session(&child).await?;
        assert_eq!(
            store
                .claim_activation(&claim(&child.id, "run", "host", Utc::now()))
                .await
                .unwrap_err(),
            ActorDirectoryError::InvalidIdentity
        );
        Ok(())
    }

    #[tokio::test]
    async fn active_grandchild_cannot_observe_middle_parent_project_rebind(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut root = Session::new("aba-root", "model");
        root.set_project_id_meta("project-a");
        let mut child = Session::new_child_of("aba-child", &root, "model", "Child");
        child.set_project_id_meta("project-a");
        let mut grandchild = Session::new_child_of("aba-grandchild", &child, "model", "Grandchild");
        grandchild.set_project_id_meta("project-a");
        store.save_session(&root).await?;
        store.save_session(&child).await?;
        store.save_session(&grandchild).await?;
        let stale_store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let now = Utc::now();
        let activation = store
            .claim_activation(&claim(&grandchild.id, "run", "host", now))
            .await?;
        child.set_project_id_meta("project-b");
        child.metadata_version += 1;
        assert_eq!(
            stale_store
                .save_runtime_state(&child)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(
            store.save_session(&child).await.unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(
            store
                .load_session(&child.id)
                .await?
                .unwrap()
                .project_id_meta()
                .as_deref(),
            Some("project-a")
        );
        let restarted = SessionStoreV2::new(home.path().to_path_buf()).await?;
        restarted.validate_fence(&activation.fence(), now).await?;
        Ok(())
    }

    #[tokio::test]
    async fn active_child_cannot_rebind_its_own_project() -> Result<(), Box<dyn std::error::Error>>
    {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut root = Session::new("own-aba-root", "model");
        root.set_project_id_meta("project-a");
        let mut child = Session::new_child_of("own-aba-child", &root, "model", "Child");
        child.set_project_id_meta("project-a");
        store.save_session(&root).await?;
        store.save_session(&child).await?;
        let now = Utc::now();
        let activation = store
            .claim_activation(&claim(&child.id, "run", "host", now))
            .await?;
        child.set_project_id_meta("project-b");
        child.metadata_version += 1;
        assert_eq!(
            store.save_runtime_state(&child).await.unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        store.validate_fence(&activation.fence(), now).await?;
        Ok(())
    }

    #[tokio::test]
    async fn recreated_middle_parent_cannot_revive_grandchild_fence(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let root = Session::new("birth-root", "model");
        let child = Session::new_child_of("birth-child", &root, "model", "Child");
        let grandchild = Session::new_child_of("birth-grandchild", &child, "model", "Grandchild");
        store.save_session(&root).await?;
        store.save_session(&child).await?;
        store.save_session(&grandchild).await?;
        let now = Utc::now();
        let activation = store
            .claim_activation(&claim(&grandchild.id, "run", "host", now))
            .await?;
        assert!(store.delete_session(&child.id).await?);
        let mut replacement = Session::new_child_of(&child.id, &root, "model", "Replacement");
        replacement.created_at = child.created_at + Duration::seconds(1);
        store.save_session(&replacement).await?;
        assert_eq!(
            store
                .validate_fence(&activation.fence(), now)
                .await
                .unwrap_err(),
            ActorDirectoryError::InvalidIdentity
        );
        Ok(())
    }

    #[tokio::test]
    async fn root_project_rebinds_only_when_no_activation_is_live(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut root = Session::new("project-root", "model");
        store.save_session(&root).await?;
        let original = store.ensure_actor(&root.id).await?;
        root.set_project_id_meta(" project-first ");
        root.metadata_version += 1;
        store.save_runtime_state(&root).await?;
        let bound = store.inspect_actor(&root.id).await?;
        assert_eq!(bound.actor.project_id.as_deref(), Some("project-first"));
        assert_eq!(bound.revision, original.revision + 1);
        root.set_project_id_meta("project-second");
        root.metadata_version += 1;
        store.save_runtime_state(&root).await?;
        let reassigned = store.inspect_actor(&root.id).await?;
        assert_eq!(
            reassigned.actor.project_id.as_deref(),
            Some("project-second")
        );
        assert_eq!(reassigned.revision, bound.revision + 1);
        let now = Utc::now();
        let active = store
            .claim_activation(&claim(&root.id, "run", "host", now))
            .await?;
        assert_eq!(active.project_id.as_deref(), Some("project-second"));

        root.set_project_id_meta("project-third");
        root.metadata_version += 1;
        store.save_runtime_state(&root).await?;
        let sidecar = home
            .path()
            .join("sessions/project-root/actor-authority.json");
        let before = fs::read(&sidecar).await?;
        assert_eq!(
            store.inspect_actor(&root.id).await.unwrap_err(),
            ActorDirectoryError::ProjectTransitionBlocked
        );
        assert_eq!(
            store
                .validate_fence(&active.fence(), now)
                .await
                .unwrap_err(),
            ActorDirectoryError::ProjectTransitionBlocked
        );
        assert_eq!(fs::read(&sidecar).await?, before);
        let reopened = SessionStoreV2::new(home.path().to_path_buf()).await?;
        assert_eq!(
            reopened.inspect_actor(&root.id).await.unwrap_err(),
            ActorDirectoryError::ProjectTransitionBlocked
        );
        Ok(())
    }

    #[tokio::test]
    async fn root_project_aba_cannot_revive_an_old_active_fence(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut root = Session::new("project-aba", "model");
        root.set_project_id_meta("project-a");
        store.save_session(&root).await?;
        let now = Utc::now();
        let activation = store
            .claim_activation(&claim(&root.id, "run", "host", now))
            .await?;
        let sidecar = home
            .path()
            .join("sessions/project-aba/actor-authority.json");
        let before = fs::read(&sidecar).await?;

        for project in ["project-b", "project-a"] {
            root.set_project_id_meta(project);
            root.metadata_version += 1;
            store.save_runtime_state(&root).await?;
        }
        assert_eq!(
            store
                .validate_fence(&activation.fence(), now)
                .await
                .unwrap_err(),
            ActorDirectoryError::ProjectTransitionBlocked
        );
        assert_eq!(fs::read(&sidecar).await?, before);
        let reopened = SessionStoreV2::new(home.path().to_path_buf()).await?;
        assert_eq!(
            reopened.inspect_actor(&root.id).await.unwrap_err(),
            ActorDirectoryError::ProjectTransitionBlocked
        );
        Ok(())
    }

    #[tokio::test]
    async fn active_root_allows_one_ui_revision_but_blocks_ambiguous_ui_gap(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut root = Session::new("project-ui", "model");
        root.set_project_id_meta("project-a");
        store.save_session(&root).await?;
        let now = Utc::now();
        let activation = store
            .claim_activation(&claim(&root.id, "run", "host", now))
            .await?;

        root.title = "One title change".into();
        root.metadata_version += 1;
        store.save_runtime_state(&root).await?;
        store.validate_fence(&activation.fence(), now).await?;
        let observed = store.inspect_actor(&root.id).await?;
        assert_eq!(observed.actor.observed_metadata_version, 1);
        let sidecar = home.path().join("sessions/project-ui/actor-authority.json");
        let before = fs::read(&sidecar).await?;

        root.pinned = true;
        root.metadata_version += 1;
        store.save_runtime_state(&root).await?;
        root.title = "Another title change".into();
        root.metadata_version += 1;
        store.save_runtime_state(&root).await?;
        assert_eq!(
            store
                .validate_fence(&activation.fence(), now)
                .await
                .unwrap_err(),
            ActorDirectoryError::ProjectTransitionBlocked
        );
        assert_eq!(fs::read(&sidecar).await?, before);
        Ok(())
    }

    #[tokio::test]
    async fn initialized_marker_prevents_lost_sidecar_from_resetting_attempt(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        store
            .save_session(&Session::new("marker-root", "model"))
            .await?;
        let sidecar = home
            .path()
            .join("sessions/marker-root/actor-authority.json");
        let marker = home
            .path()
            .join("sessions/marker-root/actor-authority.initialized.json");
        store.ensure_actor("marker-root").await?;
        assert!(sidecar.is_file() && marker.is_file());

        // Interrupted initial publication may leave only an inert Cold file.
        fs::remove_file(&marker).await?;
        let reopened = SessionStoreV2::new(home.path().to_path_buf()).await?;
        assert_eq!(
            reopened
                .ensure_actor("marker-root")
                .await?
                .actor
                .current_attempt,
            0
        );
        assert!(marker.is_file());
        reopened
            .claim_activation(&claim("marker-root", "run", "host", Utc::now()))
            .await?;
        let marker_bytes = fs::read(&marker).await?;
        fs::remove_file(&marker).await?;
        assert_eq!(
            reopened.inspect_actor("marker-root").await.unwrap_err(),
            ActorDirectoryError::Corrupt
        );
        fs::write(&marker, marker_bytes).await?;
        fs::remove_file(&sidecar).await?;
        let lost = SessionStoreV2::new(home.path().to_path_buf()).await?;
        assert_eq!(
            lost.inspect_actor("marker-root").await.unwrap_err(),
            ActorDirectoryError::Corrupt
        );
        assert_eq!(
            lost.claim_activation(&claim("marker-root", "retry", "host", Utc::now()))
                .await
                .unwrap_err(),
            ActorDirectoryError::Corrupt
        );
        assert!(!sidecar.exists());

        store
            .save_session(&Session::new("direct-claim", "model"))
            .await?;
        let direct = store
            .claim_activation(&claim("direct-claim", "run", "host", Utc::now()))
            .await?;
        assert_eq!(direct.attempt, 1);
        assert!(home
            .path()
            .join("sessions/direct-claim/actor-authority.initialized.json")
            .is_file());
        Ok(())
    }

    /// Reproduction for bigduu/Bamboo-agent#2424: a pre-schema Child was
    /// created before actor-authority existed, so its Session carries no
    /// `parent_created_at` and no recorded Actor sidecar exists for it.
    /// The strict lineage rule is intentionally UNCHANGED: such a Child is
    /// still rejected here with `InvalidIdentity`, because it can never
    /// present a valid ancestor birth proof. Exclusion from the managed
    /// directory happens one layer up in `current_user_supervisor_target`
    /// (see supervisor_current_user.rs), which skips these sessions rather
    /// than failing the whole listing page. This test documents that
    /// boundary: lineage still rejects, the directory layer excludes.
    #[tokio::test]
    async fn legacy_child_without_parent_created_at_is_still_rejected_by_lineage() {
        let home = tempfile::tempdir().unwrap();
        let store = SessionStoreV2::for_test(home.path()).await;
        let root = Session::new("legacy-birth-root", "model");
        store.save_session(&root).await.unwrap();
        // `new_child` leaves parent_created_at None: exactly the shape of a
        // Child created before this column existed.
        let child = Session::new_child("legacy-birth-child", &root.id, "model", "legacy child");
        assert_eq!(child.parent_created_at, None);
        store.save_session(&child).await.unwrap();
        let actor = bamboo_domain::ActorSession::from_session(&child).unwrap();
        assert_eq!(actor.current_attempt, 0);
        assert!(actor.ancestor_observations.is_empty());
        let rejection = store
            .validate_actor_control_lineage(&actor)
            .await
            .unwrap_err();
        assert_eq!(rejection, ActorDirectoryError::InvalidIdentity);
    }

    /// The fix must not weaken validation: a Child whose recorded parentage
    /// is genuinely inconsistent (wrong spawn depth) is still rejected.
    #[tokio::test]
    async fn inconsistent_legacy_child_depth_is_still_rejected() {
        let home = tempfile::tempdir().unwrap();
        let store = SessionStoreV2::for_test(home.path()).await;
        let root = Session::new("legacy-reject-root", "model");
        store.save_session(&root).await.unwrap();
        let mut child =
            Session::new_child("legacy-reject-child", &root.id, "model", "legacy child");
        child.spawn_depth = 7; // inconsistent with parent depth 0 + 1
        store.save_session(&child).await.unwrap();
        let actor = bamboo_domain::ActorSession::from_session(&child).unwrap();
        let rejection = store
            .validate_actor_control_lineage(&actor)
            .await
            .unwrap_err();
        assert_eq!(rejection, ActorDirectoryError::InvalidIdentity);
    }
}
