//! An active Root checkpoint has one reconciliation base. Acquire the
//! cross-process writer before reading it, and keep it until the confirmed
//! snapshot has reached the execution's cache. Publication fences still
//! re-read authority independently of this base.

use super::*;
use bamboo_domain::{RootActorRuntimePublisher, RootActorRuntimeWrite, RootCheckpointWriter};
use root_actor_runtime::conflict;

/// Only the guarded checkpoint path can construct this base. The transcript
/// belongs to Main. All candidate checks use the same effective runtime.
pub(super) struct Base {
    main: Box<Session>,
    effective: Box<Session>,
}

impl Base {
    fn read(proof: &root_actor_runtime::RootActorWriteProof) -> io::Result<Self> {
        let root = proof.checkpoint_source()?;
        let mut effective = Box::new(root.side);
        if effective
            .metadata
            .contains_key(resident_idle_assignment::PREPARED)
        {
            return Err(conflict("unexpected prepared assignment on Root"));
        }
        effective.clear_stale_root_token_budget();
        Ok(Self {
            main: Box::new(root.main),
            effective,
        })
    }

    pub(super) fn into_parts(self) -> (Box<Session>, Box<Session>) {
        (self.main, self.effective)
    }

    fn merge(&mut self, session: &mut Session) -> io::Result<()> {
        // Overlay only the control fields. Loan the transcript to the merge
        // and restore it before the full-save validators consume Main.
        let main = &mut self.main;
        let mut latest = overlay_runtime_sidecar(
            main.clone_without_transcript(),
            Some(*self.effective.clone()),
        );
        std::mem::swap(&mut latest.messages, &mut main.messages);
        std::mem::swap(
            &mut latest.provider_transcript,
            &mut main.provider_transcript,
        );
        let result = crate::session_merge::merge_checkpoint_base(session, &latest);
        std::mem::swap(&mut latest.messages, &mut main.messages);
        std::mem::swap(
            &mut latest.provider_transcript,
            &mut main.provider_transcript,
        );
        result?;
        if SessionStoreV2::ordinary_task_write_would_regress(session, &self.effective)? {
            crate::session_merge::adopt_durable_task_control_plane(session, &self.effective);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl RootCheckpointWriter for SessionStoreV2 {
    async fn checkpoint_running_root(
        &self,
        owner: &RootActorRuntimeWrite,
        session: &mut Session,
        publish: RootActorRuntimePublisher,
    ) -> io::Result<()> {
        if session.id != owner.fence.actor_id
            || session.kind != SessionKind::Root
            || !session.authority_identity.is_ordinary()
            || session.created_at != owner.created_at
            || !session
                .agent_runtime_state
                .as_ref()
                .is_some_and(|s| s.status == bamboo_domain::AgentStatusState::Running)
        {
            return Err(conflict("checkpoint requires its running ordinary Root"));
        }
        self.root_executions.before_write(owner).await?;
        let started = Instant::now();
        let guards = self.lock_root_snapshot(owner, session).await?;
        let reading = Instant::now();
        let proof = guards
            .root_actor
            .as_ref()
            .ok_or_else(|| conflict("missing Root checkpoint writer"))?
            .clone();
        let (mut base, queue_us, work_us) = Self::default_writer_job(&guards, move || {
            let work = Instant::now();
            let base = Base::read(&proof)?;
            Ok((
                base,
                work.duration_since(reading).as_micros() as u64,
                work.elapsed().as_micros() as u64,
            ))
        })
        .await?;
        let lifetime = Instant::now();
        if !self.session_lifetime_is_live(&base.main).await? {
            return Err(conflict("checkpoint Root lifetime ended"));
        }
        tracing::debug!(target: "bamboo.session_persistence", phase="root_checkpoint_read",
            queue_us, work_us, lifetime_us=lifetime.elapsed().as_micros() as u64,
            "Root writer base verified");
        let merging = Instant::now();
        // The caller can retain the runner after cancellation or an error.
        // Own the candidate until publication returns a confirmed snapshot.
        let mut candidate = Box::new(session.clone());
        base.merge(&mut candidate)?;
        tracing::debug!(target: "bamboo.session_persistence", phase="root_checkpoint_base",
            read_us = merging.duration_since(reading).as_micros() as u64,
            merge_us = merging.elapsed().as_micros() as u64,
            "Root checkpoint reconciled under physical writer");
        let checking = Instant::now();
        let save = boxed_for_debug(|| {
            self.read_full_save_state(candidate, &guards, None, None, Some(base))
        })
        .await?;
        tracing::debug!(target: "bamboo.session_persistence", phase="root_checkpoint_candidate",
            check_us=checking.elapsed().as_micros() as u64, "Root candidate checked");
        boxed_for_debug(|| self.commit_full_save(save, started, &guards, None)).await?;
        let committed = Self::publish_confirmed_root(&guards, publish).await?;
        crate::session_merge::adopt_confirmed_root(session, committed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn running_checkpoint_rejects_stale_metadata_and_unversioned_tool_changes() -> io::Result<()> {
        let mut current = Session::new("current", "model");
        current.metadata_version = 3;
        let check = |candidate: &Session| {
            SessionStoreV2::validate_root_checkpoint_context(candidate, &current)
        };
        check(&current)?;
        let mut stale = current.clone();
        stale.metadata_version -= 1;
        assert!(check(&stale).is_err());
        let mut changed = current.clone();
        changed.root_orchestration_only = true;
        assert!(check(&changed).is_err());
        let mut skipped = current.clone();
        skipped.root_mode_transition_epoch += 2;
        assert!(check(&skipped).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn running_checkpoint_version_covers_independent_writes_and_history_prefixes(
    ) -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().into()).await?;
        let mut session = Session::new("checked-source", "model");
        session.add_message(bamboo_domain::Message::user("alpha".repeat(1000)));
        store.save_session(&session).await?;
        store.flush_search_index().await;
        let directory = store.sessions_dir.join(&session.id);
        let proof = control_main::ProofCache::default();
        let current = || {
            root_actor_runtime::read_pair(&directory, &proof, control_main::ProofView::Snapshot)
                .is_ok()
        };
        assert!(current());
        let log = std::fs::read_dir(&directory)?
            .filter_map(Result::ok)
            .find(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("session.messages-")
            })
            .expect("committed message stream")
            .path();
        for path in [
            directory.join("session.json"),
            directory.join(RUNTIME_SIDECAR_FILE),
            directory.join(session_metadata::FILE_NAME),
            log.clone(),
        ] {
            let original = std::fs::read(&path)?;
            let mut changed = original.clone();
            changed[0] ^= 1;
            std::fs::write(&path, changed)?;
            assert!(!current(), "same-length change in {path:?}");
            std::fs::write(&path, original)?;
            assert!(current());
        }
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .open(log)?
            .write_all(b"uncommitted")?;
        assert!(current());
        Ok(())
    }
}
