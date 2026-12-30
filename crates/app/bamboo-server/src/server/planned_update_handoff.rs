//! Durable handoff between two desktop-owned Bamboo processes.

use bamboo_domain::session::model_context::sha256_hex;
use bamboo_domain::{
    is_root_planned_update_attempt, ActorActivationStatus, ActorDirectoryPort, AgentStatusState,
    Role, Session, Storage,
};
use bamboo_engine::session_activation::ParkedUpdateRoot;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use uuid::Uuid;

const SCHEMA_VERSION: u8 = 1;
const MAX_BYTES: u64 = 4 * 1024 * 1024;
const AUTHORIZATION_BYTES: u64 = 64;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UpdateHandoff {
    schema_version: u8,
    request: Uuid,
    pub(super) roots: Vec<ParkedUpdateRoot>,
}

/// Proof of the exact intent written before parked executions are retired.
/// Only the original Host keeps this until it has verified final closure.
pub(super) struct PublishedHandoff {
    directory: PathBuf,
    request: Uuid,
    digest: String,
}

impl PublishedHandoff {
    pub(super) fn authorize(&self) -> io::Result<()> {
        let bytes = read_bounded(&record_path(&self.directory, self.request), MAX_BYTES)?;
        if sha256_hex(&bytes) != self.digest {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Planned update intent changed before authorization",
            ));
        }
        persist_immutable(
            &self.directory,
            &authorization_path(&self.directory, self.request),
            self.digest.as_bytes(),
        )
    }
}

#[derive(Default, Serialize)]
pub(super) struct UpdateResumeReport {
    resumed: usize,
    advanced: usize,
    pending_sessions: Vec<String>,
}

impl UpdateHandoff {
    fn validate(&self, request: Uuid) -> io::Result<()> {
        let mut targets = BTreeSet::new();
        let prepared_batch = self.roots.first().map(|root| root.update_id);
        if request.is_nil()
            || self.schema_version != SCHEMA_VERSION
            || self.request != request
            || self.roots.iter().any(|root| {
                root.update_id.is_nil()
                    || Some(root.update_id) != prepared_batch
                    || root.fence.actor_id.as_str() != root.session_id
                    || root.fence.lease_epoch == 0
                    || !targets.insert(&root.session_id)
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid planned update handoff",
            ));
        }
        Ok(())
    }
}

/// The profile is already selected and owned by the desktop process. The
/// command supplies only an opaque request id, never an arbitrary file path.
fn directory(profile: &Path, create: bool) -> io::Result<PathBuf> {
    let path = profile.join("managed-update");
    if create {
        match fs::create_dir(&path) {
            Ok(()) => sync_directory(profile)?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(error),
        }
    }
    if !fs::symlink_metadata(&path)?.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid planned update directory",
        ));
    }
    Ok(path)
}

fn record_path(directory: &Path, request: Uuid) -> PathBuf {
    directory.join(format!("{request}.json"))
}

fn authorization_path(directory: &Path, request: Uuid) -> PathBuf {
    directory.join(format!("{request}.ready"))
}

#[cfg(unix)]
fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_: &Path) -> io::Result<()> {
    Ok(())
}

pub(super) fn publish(
    profile: &Path,
    request: Uuid,
    roots: &[ParkedUpdateRoot],
) -> io::Result<PublishedHandoff> {
    let handoff = UpdateHandoff {
        schema_version: SCHEMA_VERSION,
        request,
        roots: roots.to_vec(),
    };
    handoff.validate(request)?;
    let bytes = serde_json::to_vec(&handoff)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Planned update handoff is too large",
        ));
    }
    let directory = directory(profile, true)?;
    persist_immutable(&directory, &record_path(&directory, request), &bytes)?;
    Ok(PublishedHandoff {
        directory,
        request,
        digest: sha256_hex(&bytes),
    })
}

fn persist_immutable(directory: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(directory)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    match file.persist_noclobber(path) {
        Ok(_) => (),
        Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => {
            if read_bounded(path, bytes.len() as u64)?.as_slice() != bytes {
                return Err(error.error);
            }
        }
        Err(error) => return Err(error.error),
    }
    sync_directory(directory)
}

fn read_bounded(path: &Path, max_bytes: u64) -> io::Result<Vec<u8>> {
    read_update_file(
        path,
        max_bytes,
        "Invalid planned update record",
        "Planned update handoff is too large",
    )
}

pub(super) fn read_update_file(
    path: &Path,
    max_bytes: u64,
    invalid: &'static str,
    too_large: &'static str,
) -> io::Result<Vec<u8>> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() > max_bytes {
        return Err(io::Error::new(io::ErrorKind::InvalidData, invalid));
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(max_bytes + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max_bytes {
        return Err(io::Error::new(io::ErrorKind::InvalidData, too_large));
    }
    Ok(bytes)
}

/// A Root keeps only its most recent predecessor. Seal the exact, authorized
/// batch once all members have advanced, before another update can replace
/// that evidence. This receipt never authorizes desktop execution.
#[derive(Debug)]
struct VerifiedHandoff {
    directory: PathBuf,
    record: UpdateHandoff,
    settlement: String,
}

impl VerifiedHandoff {
    fn settlement_path(&self) -> PathBuf {
        self.directory
            .join(format!("{}.settled", self.record.request))
    }

    fn settled(&self) -> io::Result<bool> {
        match read_bounded(&self.settlement_path(), self.settlement.len() as u64) {
            Ok(bytes) if bytes == self.settlement.as_bytes() => Ok(true),
            Ok(_) => Err(io::ErrorKind::InvalidData.into()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn seal(self) -> io::Result<()> {
        tokio::task::spawn_blocking(move || {
            persist_immutable(
                &self.directory,
                &self.settlement_path(),
                self.settlement.as_bytes(),
            )
        })
        .await
        .map_err(io::Error::other)?
    }
}

fn read(profile: &Path, request: Uuid) -> io::Result<VerifiedHandoff> {
    let directory = directory(profile, false)?;
    let bytes = read_bounded(&record_path(&directory, request), MAX_BYTES)?;
    let handoff: UpdateHandoff = serde_json::from_slice(&bytes)?;
    handoff.validate(request)?;
    let authorization = read_bounded(
        &authorization_path(&directory, request),
        AUTHORIZATION_BYTES,
    )?;
    let digest = sha256_hex(&bytes);
    if digest.as_bytes() != authorization.as_slice() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Planned update authorization does not match its intent",
        ));
    }
    Ok(VerifiedHandoff {
        directory,
        record: handoff,
        settlement: format!("settled-v1:{digest}"),
    })
}

enum RootReplay {
    Retry,
    Advanced,
    Pending,
}

fn continued_checkpoint(root: &ParkedUpdateRoot, session: &Session) -> bool {
    if session
        .agent_runtime_state
        .as_ref()
        .is_some_and(|runtime| runtime.status == AgentStatusState::Initializing)
    {
        return false;
    }
    let Some((before, after)) = session.messages.split_at_checked(root.message_count) else {
        return false;
    };
    after
        .iter()
        .any(|message| matches!(message.role, Role::Assistant | Role::Tool))
        && before
            .last()
            .is_some_and(|message| message.id == root.message_id)
        && ParkedUpdateRoot::hash_transcript(before)
            .is_ok_and(|hash| hash == root.transcript_sha256)
}

async fn observe_root(state: &crate::app_state::AppState, root: &ParkedUpdateRoot) -> RootReplay {
    let Ok(actor) = state.session_store.inspect_actor(&root.session_id).await else {
        return RootReplay::Pending;
    };
    let Some(owner) = actor
        .activation
        .filter(|_| actor.actor.session_created_at == root.created_at)
    else {
        return RootReplay::Pending;
    };
    let Ok(Some(session)) = state.session_store.load_session(&root.session_id).await else {
        return RootReplay::Pending;
    };
    if session.created_at != root.created_at
        || session.project_id_meta() != root.project_id
        || !session
            .conversation_reset_sha256()
            .is_ok_and(|hash| hash == root.conversation_reset_sha256)
    {
        return RootReplay::Pending;
    }
    if bamboo_storage::SessionStoreV2::root_completed_planned_update(&session, &root.fence) {
        return RootReplay::Advanced;
    }
    let original =
        owner.matches_fence(&root.fence) && owner.status == ActorActivationStatus::Succeeded;
    let same_origin = owner.lease_epoch > root.fence.lease_epoch
        && is_root_planned_update_attempt(&owner.lease_owner, &root.fence);
    if same_origin
        && owner.checkpoint_revision != 0
        && !session.is_parked_for_planned_update()
        && bamboo_storage::SessionStoreV2::root_runtime_matches_activation(&session, &owner.fence())
            .unwrap_or(false)
        && ((owner.status == ActorActivationStatus::Succeeded
            && session.last_run_status().as_deref() == Some("completed"))
            || continued_checkpoint(root, &session))
    {
        return RootReplay::Advanced;
    }

    let abandoned_attempt = same_origin
        && owner.checkpoint_revision == 0
        && (matches!(
            owner.status,
            ActorActivationStatus::Cancelled | ActorActivationStatus::Failed
        ) || (owner.status.is_live() && owner.lease_expires_at <= chrono::Utc::now()));
    if !original && !abandoned_attempt {
        return RootReplay::Pending;
    }
    let original_pause = session.is_parked_for_planned_update()
        && bamboo_storage::SessionStoreV2::root_runtime_matches_activation(&session, &root.fence)
            .unwrap_or(false);
    let unstarted_startup = abandoned_attempt
        && bamboo_storage::SessionStoreV2::root_has_unstarted_planned_update_projection(
            &session, &owner,
        )
        .unwrap_or(false);
    if (original_pause || unstarted_startup)
        && root.matches_checkpoint(&session)
        && !state
            .session_activation_router
            .owns_run(&root.session_id, &owner.run_id)
            .await
    {
        return RootReplay::Retry;
    }
    RootReplay::Pending
}

async fn confirm_previous(state: &crate::app_state::AppState, request: Uuid) -> io::Result<bool> {
    let profile = state.app_data_dir.clone();
    let unsealed = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let handoff = read(&profile, request)?;
        Ok((!handoff.settled()?).then_some(handoff))
    })
    .await
    .map_err(io::Error::other)??;
    let Some(handoff) = unsealed else {
        return Ok(true);
    };
    // Migrate only historical records with proof for every member. Never
    // replay a parked Root while inspecting an unrelated update.
    for root in &handoff.record.roots {
        if !matches!(observe_root(state, root).await, RootReplay::Advanced) {
            return Ok(false);
        }
    }
    handoff.seal().await?;
    Ok(true)
}

// An uncertain batch holds standalone monitoring but must not prevent us
// from preserving the remaining proofs before another desktop continuation.
pub(super) async fn updates_settled(
    state: &crate::app_state::AppState,
    current: Option<Uuid>,
) -> io::Result<bool> {
    let path = match directory(&state.app_data_dir, false) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error),
    };
    let mut files = tokio::fs::read_dir(path).await?;
    let mut complete = true;
    while let Some(file) = files.next_entry().await? {
        let path = file.path();
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let Some(request) = path
            .file_stem()
            .and_then(|id| id.to_str())
            .and_then(|id| Uuid::parse_str(id).ok())
        else {
            complete = false;
            continue;
        };
        if Some(request) == current {
            continue;
        }
        // Desktop is only backfilling missing receipts. The standalone
        // admission path always validates the intent, authorization and seal.
        if current.is_some()
            && tokio::fs::try_exists(path.with_extension("settled"))
                .await
                .unwrap_or(false)
        {
            continue;
        }
        complete &= confirm_previous(state, request).await.unwrap_or(false);
    }
    Ok(complete)
}

impl crate::app_state::AppState {
    pub(crate) async fn resume_standalone_monitoring(&self) {
        self.tickets
            .resume_project_monitoring(async { updates_settled(self, None).await.unwrap_or(false) })
            .await;
    }
}

/// Called after the desktop has verified its replacement runtime. Only durable
/// progress by the authorized continuation completes a recorded member.
pub(super) async fn resume(
    state: &crate::app_state::AppState,
    request: Uuid,
) -> io::Result<UpdateResumeReport> {
    let profile = state.app_data_dir.clone();
    let handoff = tokio::task::spawn_blocking(move || read(&profile, request))
        .await
        .map_err(io::Error::other)??;
    // The first upgraded Host may itself be a managed replacement. Preserve
    // earlier completions while their predecessor digests are still current.
    // This is best effort and never gates the actual desktop resume.
    let _ = updates_settled(state, Some(request)).await;
    let mut report = UpdateResumeReport::default();
    for root in &handoff.record.roots {
        match observe_root(state, root).await {
            RootReplay::Advanced => {
                report.advanced += 1;
                continue;
            }
            RootReplay::Retry => {
                let dispatched = match state
                    .child_completion_coordinator
                    .resume_planned_update_root(root)
                    .await
                {
                    Ok(dispatched) => dispatched,
                    Err(error) => {
                        tracing::warn!(session_id = %root.session_id, %error, "Planned update session recovery remains pending");
                        false
                    }
                };
                if matches!(observe_root(state, root).await, RootReplay::Advanced) {
                    if dispatched {
                        report.resumed += 1;
                    } else {
                        // A legacy Manager handoff can finish without a model turn.
                        report.advanced += 1;
                    }
                    continue;
                }
            }
            RootReplay::Pending => (),
        }
        report.pending_sessions.push(root.session_id.clone());
    }
    if report.pending_sessions.is_empty() {
        // A failed write leaves monitoring subject to live proof. It cannot
        // undo a desktop continuation that already completed.
        if let Err(error) = handoff.seal().await {
            tracing::warn!(%error, "Could not record planned update settlement");
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_settlement_is_bound_to_one_authorized_handoff() {
        let profile = tempfile::tempdir().unwrap();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        for request in [first, second] {
            publish(profile.path(), request, &[])
                .unwrap()
                .authorize()
                .unwrap();
        }
        let confirmed = read(profile.path(), first).unwrap();
        assert!(!confirmed.settled().unwrap());
        confirmed.seal().await.unwrap();
        let confirmed = read(profile.path(), first).unwrap();
        assert!(confirmed.settled().unwrap());
        let pending = read(profile.path(), second).unwrap();
        fs::copy(confirmed.settlement_path(), pending.settlement_path()).unwrap();
        assert!(pending.settled().is_err());
        fs::write(authorization_path(&confirmed.directory, first), b"stale").unwrap();
        assert!(read(profile.path(), first).is_err());
    }

    #[test]
    fn reopens_exact_request_and_rejects_a_record_from_another_update() {
        let profile = tempfile::TempDir::new().unwrap();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let intent = publish(profile.path(), first, &[]).unwrap();
        assert_eq!(
            read(profile.path(), first).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        intent.authorize().unwrap();
        let repeated = publish(profile.path(), first, &[]).unwrap();
        repeated.authorize().unwrap();
        assert!(read(profile.path(), first).unwrap().record.roots.is_empty());
        assert!(read(profile.path(), second).is_err());
        let folder = directory(profile.path(), false).unwrap();
        fs::copy(record_path(&folder, first), record_path(&folder, second)).unwrap();
        assert_eq!(
            read(profile.path(), second).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        let mut changed = File::options()
            .append(true)
            .open(record_path(&folder, first))
            .unwrap();
        changed.write_all(b"\n").unwrap();
        assert_eq!(
            read(profile.path(), first).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            intent.authorize().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}
