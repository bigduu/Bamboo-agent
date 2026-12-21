//! Prepare a private append against an observed Root version. Only the
//! physical writer can accept it, rebase it or publish it. The version never
//! substitutes for live authorization, actor lease or Task checks.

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

// Compare contents rather than timestamps or a search marker. Runtime and
// presentation can change independently of Main. Only committed JSONL
// prefixes are part of this version, not a writer's uncommitted tail.
#[derive(PartialEq, Eq)]
struct Source {
    main: Vec<u8>,
    runtime: Vec<u8>,
    presentation: Option<Vec<u8>>,
}

struct Prepared {
    source: Source,
    logs: Vec<history_log::CheckedLog>,
    base: Base,
    candidate: Box<Session>,
}

impl Prepared {
    fn prepare(directory: &Path, mut candidate: Box<Session>) -> io::Result<Self> {
        let source = Source::read(directory)?;
        let mut logs = Vec::new();
        let mut base = source.decode(directory, &mut logs)?;
        base.merge(&mut candidate)?;
        Ok(Self {
            source,
            logs,
            base,
            candidate,
        })
    }

    fn matches(&self, current: &Source) -> bool {
        self.source == *current && self.logs.iter().all(|log| log.current().unwrap_or(false))
    }
}

impl Source {
    fn read(directory: &Path) -> io::Result<Self> {
        let path = directory.join("session.json");
        let side = directory.join(RUNTIME_SIDECAR_FILE);
        if !std::fs::symlink_metadata(directory)?.is_dir()
            || !std::fs::symlink_metadata(&path)?.is_file()
            || !std::fs::symlink_metadata(&side)?.is_file()
        {
            return Err(conflict(
                "checkpoint requires a regular canonical Root pair",
            ));
        }
        Ok(Self {
            main: std::fs::read(path)?,
            runtime: std::fs::read(side)?,
            presentation: session_metadata::read_bytes(directory)?,
        })
    }

    fn decode(
        &self,
        directory: &Path,
        logs: &mut Vec<history_log::CheckedLog>,
    ) -> io::Result<Base> {
        let bytes = history_log::checked(
            &directory.join("session.json"),
            cold_main::decode(self.main.clone())?,
            logs,
        )?;
        let main = Box::new(control_main::full_session(&bytes)?);
        let runtime: Box<Session> = if joint_runtime::linked(&self.runtime) {
            Box::new(joint_runtime::project(&main, &self.runtime)?)
        } else {
            serde_json::from_slice(&self.runtime)?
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
        if let Some(bytes) = &self.presentation {
            serde_json::from_slice::<session_metadata::Presentation>(bytes)?
                .apply(&mut effective)?;
        }
        effective.clear_stale_root_token_budget();
        Ok(Base {
            pair: Pair { main, runtime },
            effective,
        })
    }
}

impl Base {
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
        validate_session_id(&session.id)?;
        self.root_heartbeats.before_write(owner).await?;
        let started = Instant::now();
        let directory = self.sessions_dir.join(&session.id);
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let observed = directory.clone();
        let candidate = Box::new(session.clone());
        // A read racing a replacement can see a mixed pair or retired logs.
        // Only a locked observation can make that a permanent error.
        let (lifecycle, prepared) = tokio::task::spawn_blocking(move || {
            let prepared = Prepared::prepare(&observed, candidate).ok();
            (lifecycle, prepared)
        })
        .await?;
        let prepared_at = Instant::now();
        let guards = self
            .lock_root_snapshot_under_lifecycle(owner, session, lifecycle)
            .await?;
        let checking = Instant::now();
        let (mut base, accepted) = Self::default_writer_job(&guards, move || {
            let current = Source::read(&directory)?;
            if let Some(prepared) = prepared.filter(|p| p.matches(&current)) {
                return Ok((prepared.base, Some(prepared.candidate)));
            }
            Ok((current.decode(&directory, &mut Vec::new())?, None))
        })
        .await?;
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
        let reused = accepted.is_some();
        let candidate = match accepted {
            Some(candidate) => candidate,
            None => {
                // Discard the entire stale merge. Replaying its result could
                // resurrect control state or duplicate a peer's messages.
                let mut candidate = Box::new(session.clone());
                base.merge(&mut candidate)?;
                candidate
            }
        };
        tracing::debug!(target: "bamboo.session_persistence", phase="root_checkpoint_base",
            reused,
            optimistic_us = prepared_at.duration_since(started).as_micros() as u64,
            read_us = merging.duration_since(checking).as_micros() as u64,
            merge_us = merging.elapsed().as_micros() as u64,
            "Root checkpoint version checked under physical writer");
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
        let prepared = Prepared::prepare(&directory, Box::new(session))?;
        let current = || Ok::<_, io::Error>(prepared.matches(&Source::read(&directory)?));
        assert!(current()?);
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
            assert!(!current()?, "same-length change in {path:?}");
            std::fs::write(&path, original)?;
            assert!(current()?);
        }
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .open(log)?
            .write_all(b"uncommitted")?;
        assert!(current()?);
        Ok(())
    }
}
