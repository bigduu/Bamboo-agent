//! Prepare the actual fenced Root publication before any workspace mutation.
use super::*;
use bamboo_domain::storage::{RootActorRuntimePublisher, RootActorRuntimeWrite};

/// The underlying full-save writer guards live through file application and
/// publication. Dropping this value before commit never writes session bytes.
pub struct PreparedMessageRestore<'a> {
    store: &'a SessionStoreV2,
    guards: Arc<DefaultWriterGuards>,
    save: Box<FullSaveState>,
    runtime_path: PathBuf,
    old_main: Vec<u8>,
    old_runtime: Vec<u8>,
}

/// Distinguish a rejected publication from a failed acknowledgement. Only a
/// provably unchanged Main permits reversing the workspace transaction.
pub enum RestorePublication {
    Committed,
    Uncommitted { runtime_restored: bool },
}

impl SessionStoreV2 {
    /// The normal writer can reinsert already admitted supervised inputs.
    /// Preview must never promise to discard those protected messages.
    pub fn check_message_prefix(session: &Session, keep: usize) -> io::Result<()> {
        if keep == 0
            || keep >= session.messages.len()
            || !bamboo_domain::SessionCallerReference::from(session).is_ordinary_root()
        {
            return Err(io::Error::other("invalid Root checkpoint boundary"));
        }
        if let Some(outcomes) = session
            .runtime_metadata
            .as_ref()
            .and_then(|meta| meta.supervised_root_outcomes.as_ref())
        {
            let mut candidate = session.clone();
            candidate.messages.truncate(keep);
            rebase_supervised_input_transcript(&mut candidate, session, outcomes)?;
            if candidate.messages.len() != keep {
                return Err(io::Error::other("cannot discard admitted Root inputs"));
            }
        }
        Ok(())
    }

    /// Re-read under the Root writer guards, then run normal full-save
    /// reconciliation and verify that it preserved the requested prefix.
    pub async fn prepare_message_restore(
        &self,
        owner: &RootActorRuntimeWrite,
        expected: &Session,
        keep: usize,
    ) -> io::Result<PreparedMessageRestore<'_>> {
        validate_session_id(&expected.id)?;
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let writer = self
            .acquire_session_write_lock(&expected.id, SaveKind::Full)
            .await?;
        let directory = self.sessions_dir.join(&expected.id);
        let proof = root_actor_runtime::RootActorWriteProof::new(directory.clone(), owner.clone());
        let guards = DefaultWriterGuards::shared_with_root_actor(
            lifecycle,
            runtime_task,
            writer,
            Some(proof),
        );
        let mut current = self
            .load_session_unlocked(&expected.id)
            .await?
            .ok_or_else(|| io::Error::other("session no longer exists"))?;
        if serde_json::to_value(&current)? != serde_json::to_value(expected)? {
            return Err(io::Error::other("session changed during restore"));
        }
        Self::check_message_prefix(&current, keep)?;
        current.messages.truncate(keep);
        current.clear_derived_context_state();
        current.updated_at = Utc::now();
        let mut save = boxed_for_debug(|| {
            self.read_full_save_state(Box::new(current.clone()), &guards, None, None, None)
        })
        .await?;
        boxed_for_debug(|| Self::reconcile_full_save(&mut save, &guards)).await?;
        if serde_json::to_value(&save.candidate.messages)?
            != serde_json::to_value(&current.messages)?
        {
            return Err(io::Error::other(
                "checkpoint prefix changed during reconciliation",
            ));
        }
        let runtime_path = directory.join(RUNTIME_SIDECAR_FILE);
        let old_main = tokio::fs::read(&save.current_main).await?;
        let old_runtime = tokio::fs::read(&runtime_path).await?;
        Ok(PreparedMessageRestore {
            store: self,
            guards,
            save,
            runtime_path,
            old_main,
            old_runtime,
        })
    }
}

impl PreparedMessageRestore<'_> {
    /// Publish once. A failure after Main commits may leave derived indexes
    /// incomplete. Report uncertainty rather than moving files back.
    pub async fn commit(
        mut self,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<RestorePublication> {
        let started = Instant::now();
        if let Err(error) = boxed_for_debug(|| {
            self.store
                .publish_full_save(&mut self.save, started, &self.guards, None)
        })
        .await
        {
            if tokio::fs::read(&self.save.current_main).await? != self.old_main {
                return Err(error);
            }
            tracing::warn!(%error,"Root checkpoint publication stopped before Main");
            let runtime_restored = match tokio::fs::read(&self.runtime_path).await {
                Ok(bytes) if bytes == self.old_runtime => true,
                _ => self
                    .store
                    .write_default_bytes(&self.runtime_path, self.old_runtime, &self.guards)
                    .await
                    .is_ok(),
            };
            return Ok(RestorePublication::Uncommitted { runtime_restored });
        }
        self.store
            .publish_root_actor_runtime(&self.guards, publish)
            .await?;
        Ok(RestorePublication::Committed)
    }
}
