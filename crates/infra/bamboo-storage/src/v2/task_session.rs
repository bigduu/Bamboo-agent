//! Task-only access shares the canonical Session lock with full writers.
//! Legacy journals still coordinate with their existing profile guards, but
//! every publication and undo also locks the actual targets.

use super::*;
use bamboo_domain::{RootActorRuntimePublisher, TaskControlPlaneWriter};

pub(super) enum TaskActorProof {
    Root(root_actor_runtime::RootActorWriteProof),
    Child(child_actor_runtime::ChildActorWriteProof),
}

impl TaskActorProof {
    pub(super) fn validate(&self, session: &Session) -> io::Result<()> {
        match self {
            Self::Root(proof) => proof.validate_candidate(session),
            Self::Child(proof) => proof.validate_candidate(session),
        }
    }

    pub(super) fn current(&self) -> io::Result<Session> {
        match self {
            Self::Root(proof) => proof.validate(),
            Self::Child(proof) => proof.validate(),
        }
    }

    pub(super) fn root(&self) -> Option<&root_actor_runtime::RootActorWriteProof> {
        match self {
            Self::Root(proof) => Some(proof),
            Self::Child(_) => None,
        }
    }
}

pub(crate) fn task_targets_match(expected: &Session, current: &Session) -> io::Result<bool> {
    Ok(expected.id == current.id
        && TaskConversationWitness::capture(expected)?
            == TaskConversationWitness::capture(current)?
        && expected.metadata.get(SIDE_CHAT_CLEAR_EPOCH_KEY)
            == current.metadata.get(SIDE_CHAT_CLEAR_EPOCH_KEY))
}

impl SessionStoreV2 {
    pub(super) async fn lock_task_pair_sessions(
        &self,
        first: &str,
        second: &str,
        transaction: &RuntimeTaskTransactionWriteGuard,
    ) -> io::Result<RuntimeTaskPairGuard> {
        let sessions = self
            .acquire_session_maintenance_locks(vec![first, second])
            .await?;
        Ok(Arc::new((sessions, transaction.clone())))
    }

    // The target's Session lock keeps its own journal family stable. A marker
    // for an unrelated target can be renamed after enumeration.
    async fn pending_task_pair(&self, id: &str) -> io::Result<Option<(String, String)>> {
        for path in self.runtime_task_journal_paths().await? {
            match self.read_runtime_task_journal(&path).await {
                Ok(journal)
                    if journal.first.session_id == id || journal.second.session_id == id =>
                {
                    return Ok(Some((journal.first.session_id, journal.second.session_id)));
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    async fn ensure_task_target_available(&self, id: &str) -> io::Result<()> {
        // Behavior-stamp migration retains its full-store maintenance
        // boundary. Detect a pending operation without reading its payload.
        self.ensure_no_session_version_migration_locked().await?;
        for path in self.session_copy_journal_paths().await? {
            match self.read_session_copy_journal(&path).await {
                Ok(journal) if journal.target_id == id => {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "session copy recovery is required for this Task target",
                    ));
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub(super) async fn load_scoped_task_session(&self, id: &str) -> io::Result<Option<Session>> {
        validate_session_id(id)?;
        if self.resolve_rel_path(id).await.is_none() && id != DEFAULT_SUPERVISOR_SESSION_ID {
            self.ensure_no_unindexed_root(id).await?;
            return Ok(None);
        }
        let _guard = self.acquire_session_maintenance_lock(id).await?;
        self.load_scoped_task_session_locked(id).await
    }

    /// The caller already owns this Session's maintenance lock.
    pub(super) async fn load_scoped_task_session_locked(
        &self,
        id: &str,
    ) -> io::Result<Option<Session>> {
        self.ensure_task_target_available(id).await?;
        if self.pending_task_pair(id).await?.is_some() {
            return Err(Self::runtime_task_recovery_error());
        }
        let current = self.load_runtime_control_plane_unchecked(id).await?;
        if current.as_ref().is_some_and(|current| current.id != id) {
            return Err(crate::invalid_data(
                "Task snapshot does not match its Session ID",
            ));
        }
        if let Some(mut side) = current {
            if task_status_update::task_edit_guard().is_some() {
                // Compare the same Main-owned clear marker on both sides
                // of the write while keeping all Task data sidecar-owned.
                let (_, canonical) = self.validate_runtime_task_execution_contract(&side).await?;
                retain_side_chat_clear_epoch(&canonical, &mut side);
            }
            return Ok(Some(side));
        }
        Ok(None)
    }

    pub(super) async fn commit_scoped_task_session(
        &self,
        original: &Session,
        updated: &Session,
        writer: Option<TaskControlPlaneWriter<'_>>,
        publish: Option<RootActorRuntimePublisher>,
    ) -> io::Result<Option<Session>> {
        let id = &original.id;
        let mut guard = Arc::new(
            self.acquire_session_write_lock(id, SaveKind::Runtime)
                .await?,
        );
        self.ensure_task_target_available(id).await?;
        if let Some((first, second)) = self.pending_task_pair(id).await? {
            // Recovery takes the older transaction gate before the pair's
            // Session locks. Release our single lock before entering it.
            drop(guard);
            self.recover_task_control_plane_transaction(&first, &second)
                .await?;
            guard = Arc::new(
                self.acquire_session_write_lock(id, SaveKind::Runtime)
                    .await?,
            );
            self.ensure_task_target_available(id).await?;
            if self.pending_task_pair(id).await?.is_some() {
                return Err(Self::runtime_task_recovery_error());
            }
        }
        let proof = match writer {
            Some(TaskControlPlaneWriter::Root(owner)) => Some(TaskActorProof::Root(
                root_actor_runtime::RootActorWriteProof::new(
                    self.sessions_dir.join(id),
                    owner.clone(),
                ),
            )),
            Some(TaskControlPlaneWriter::Child(owner)) => Some(TaskActorProof::Child(
                child_actor_runtime::ChildActorWriteProof::new(
                    self.sessions_dir.clone(),
                    owner.clone(),
                )?,
            )),
            None => None,
        };
        let mut task = None;
        loop {
            let Some((committed, sidecar)) = self
                .prepare_task_control_plane_if_matches(original, updated, proof.as_ref())
                .await?
            else {
                return Ok(None);
            };
            if !sidecar.availability_changed || task.is_some() {
                let guards = (guard, task);
                self.publish_task_sidecar(sidecar, &guards, proof, publish)
                    .await?;
                self.record_runtime_task_durability_event(
                    RuntimeTaskDurabilityEvent::SingleUpdatedSidecarPublished,
                );
                return Ok(Some(committed));
            }

            // Keep ordinary Task writes independent of the profile gate.
            // For a crossing, exclude snapshots between the marker and
            // sidecar replacements. Re-enter in Task -> Session order and
            // revalidate the CAS against any intervening writer.
            drop(guard);
            drop(sidecar);
            drop(committed);
            task = Some(Arc::new(self.lock_runtime_task_transaction_shared().await?));
            guard = Arc::new(
                self.acquire_session_write_lock(id, SaveKind::Runtime)
                    .await?,
            );
            self.ensure_task_target_available(id).await?;
            if self.pending_task_pair(id).await?.is_some() {
                return Err(Self::runtime_task_recovery_error());
            }
        }
    }
}
