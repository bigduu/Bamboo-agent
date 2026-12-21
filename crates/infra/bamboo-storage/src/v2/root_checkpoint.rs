//! An active Root checkpoint has one reconciliation base. Acquire the
//! cross-process writer before reading it, and keep it until the confirmed
//! snapshot has reached the execution's cache. Publication fences still
//! re-read authority independently of this base.

use super::*;
use bamboo_domain::{RootActorRuntimePublisher, RootActorRuntimeWrite, RootCheckpointWriter};
use root_actor_runtime::conflict;

/// Keep the unmodified pair for validation. Runtime normalization uses the
/// presentation overlay, while Main remains the sole transcript authority.
pub(super) struct Pair {
    pub(super) main: Box<Session>,
    pub(super) runtime: Box<Session>,
}

pub(super) struct Base {
    pub(super) pair: Pair,
    pub(super) effective: Box<Session>,
}

impl Base {
    fn read(directory: &Path, proof: &control_main::ProofCache) -> io::Result<Self> {
        let side = directory.join(RUNTIME_SIDECAR_FILE);
        if !std::fs::symlink_metadata(directory)?.is_dir()
            || !std::fs::symlink_metadata(&side)?.is_file()
        {
            return Err(conflict(
                "checkpoint requires a regular canonical Root pair",
            ));
        }
        let main = Box::new(proof.snapshot(&directory.join("session.json"))?);
        let bytes = std::fs::read(side)?;
        let runtime: Box<Session> = if joint_runtime::linked(&bytes) {
            Box::new(joint_runtime::project(&main, &bytes)?)
        } else {
            serde_json::from_slice(&bytes)?
        };
        supervisor::validate_identity(&runtime)?;
        supervisor::reject_main_only_outcomes_in_sidecar(&runtime)?;
        supervisor::validate_overlay(&main, Some(&runtime))?;
        if runtime
            .metadata
            .contains_key(resident_idle_assignment::PREPARED)
        {
            return Err(conflict("unexpected prepared assignment on Root"));
        }
        let mut effective = runtime.clone();
        if let Some(metadata) = session_metadata::read(directory)? {
            metadata.apply(&mut effective)?;
        }
        effective.clear_stale_root_token_budget();
        Ok(Self {
            pair: Pair { main, runtime },
            effective,
        })
    }

    fn merge(&mut self, session: &mut Session) -> io::Result<()> {
        // Overlay only the control fields. Loan the transcript to the merge
        // and restore it before the full-save validators consume Main.
        let main = &mut self.pair.main;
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
        let directory = self.sessions_dir.join(&session.id);
        let reading = Instant::now();
        let proof = guards
            .root_actor
            .as_ref()
            .ok_or_else(|| conflict("missing Root checkpoint writer"))?
            .main_proof();
        let mut base =
            Self::default_writer_job(&guards, move || Base::read(&directory, &proof)).await?;
        if !self.session_lifetime_is_live(&base.pair.main).await? {
            return Err(conflict("checkpoint Root lifetime ended"));
        }
        self.validate_root_tool_authority_overlay(
            &session.id,
            &base.pair.main,
            Some(&base.effective),
        )
        .await?;
        let merging = Instant::now();
        // The caller can retain the runner after cancellation or an error.
        // Own the candidate until publication returns a confirmed snapshot.
        let mut candidate = Box::new(session.clone());
        base.merge(&mut candidate)?;
        tracing::debug!(target: "bamboo.session_persistence", phase="root_checkpoint_base",
            read_us = merging.duration_since(reading).as_micros() as u64,
            merge_us = merging.elapsed().as_micros() as u64,
            "Root checkpoint reconciled under physical writer");
        let save = boxed_for_debug(|| {
            self.read_full_save_state(candidate, &guards, None, None, Some(base))
        })
        .await?;
        boxed_for_debug(|| self.commit_full_save(save, started, &guards, None)).await?;
        let committed = Self::publish_confirmed_root(&guards, publish).await?;
        crate::session_merge::adopt_confirmed_root(session, committed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let current = || Base::read(&directory, &proof).is_ok();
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
