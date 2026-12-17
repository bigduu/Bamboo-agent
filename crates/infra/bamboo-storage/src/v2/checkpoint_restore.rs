use super::*;

impl SessionStoreV2 {
    /// Re-read the canonical conversation under the same writer guards used
    /// for publication. Another Host can append during workspace preparation.
    /// Never reconstruct a removed session or install a client-supplied prefix.
    pub async fn restore_message_prefix(
        &self,
        expected: &Session,
        keep: usize,
    ) -> io::Result<Session> {
        if keep == 0 || keep >= expected.messages.len() {
            return Err(io::Error::other("invalid checkpoint boundary"));
        }
        let started = Instant::now();
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let runtime_task = self.lock_runtime_task_sidecar_shared().await?;
        let writer = self
            .acquire_session_write_lock(&expected.id, SaveKind::Full)
            .await?;
        let guards = DefaultWriterGuards::shared(lifecycle, runtime_task, writer);
        let mut current = self
            .load_session_unlocked(&expected.id)
            .await?
            .ok_or_else(|| io::Error::other("session no longer exists"))?;
        if serde_json::to_value(&current)? != serde_json::to_value(expected)? {
            return Err(io::Error::other("session changed during restore"));
        }
        current.messages.truncate(keep);
        current.clear_derived_context_state();
        current.updated_at = Utc::now();
        boxed_for_debug(|| self.save_session_after_lock(&current, started, &guards, None)).await?;
        Ok(current)
    }
}
