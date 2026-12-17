use super::*;
use bamboo_domain::storage::{RootActorRuntimePublisher, RootActorRuntimeWrite};

impl SessionStoreV2 {
    /// Guard a history rewrite with the exact Root actor and compare the
    /// durable conversation again at the publication boundary. File rollback
    /// is owned by the caller. No client-supplied prefix is ever installed.
    pub async fn restore_message_prefix(
        &self,
        owner: &RootActorRuntimeWrite,
        expected: &Session,
        keep: usize,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<()> {
        validate_session_id(&expected.id)?;
        if keep == 0
            || keep >= expected.messages.len()
            || !bamboo_domain::SessionCallerReference::from(expected).is_ordinary_root()
        {
            return Err(io::Error::other("invalid Root checkpoint boundary"));
        }
        let started = Instant::now();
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
        let runtime_path = directory.join(RUNTIME_SIDECAR_FILE);
        let main_path = directory.join("session.json");
        let old_main = tokio::fs::read(&main_path).await?;
        let old_runtime = tokio::fs::read(&runtime_path).await?;
        current.messages.truncate(keep);
        current.clear_derived_context_state();
        current.updated_at = Utc::now();
        if let Err(error) =
            boxed_for_debug(|| self.save_session_after_lock(&current, started, &guards, None)).await
        {
            // Full saves publish runtime before Main. Restore the prior bytes
            // only while we still own the writer and Main is provably unchanged.
            if tokio::fs::read(&main_path).await? == old_main
                && tokio::fs::read(&runtime_path).await? != old_runtime
            {
                self.write_default_bytes(&runtime_path, old_runtime, &guards)
                    .await?;
            }
            return Err(error);
        }
        self.publish_root_actor_runtime(&guards, publish).await
    }
}
