//! A queued checkpoint identifies a commit, not a live session or an open
//! writer. Materialize only the last job surviving per-session coalescing.
use super::*;

#[derive(Debug)]
pub(super) struct CheckpointProjection {
    pub(super) session_id: String,
    pub(super) lock: PathBuf,
    pub(super) revision_path: PathBuf,
    pub(super) revision: String,
    pub(super) manifest: [u8; 32],
}

struct VerifiedCheckpoint {
    session: Arc<Session>,
    compaction: Option<checkpoint_log::Compaction>,
}

impl CheckpointProjection {
    pub(super) async fn apply(&self, index: &SessionSearchIndex) -> io::Result<()> {
        let path = self.revision_path.clone();
        let revision = self.revision.clone();
        let manifest = self.manifest;
        let snapshot =
            tokio::task::spawn_blocking(move || Self::read(&path, &revision, &manifest)).await??;
        let Some(VerifiedCheckpoint {
            session,
            compaction,
        }) = snapshot
        else {
            return Ok(());
        };
        if session.id != self.session_id || session.kind != SessionKind::Root {
            return Err(io::Error::other("checkpoint projection identity changed"));
        }
        // The SQLite transaction checks the revision again. Compaction
        // independently rechecks the exact generation under a try-lock.
        let (indexed, compacted) = tokio::join!(
            index.upsert_session_if_current(session, &self.revision_path, &self.revision),
            async {
                match compaction {
                    Some(plan) => {
                        plan.publish(
                            self.lock.clone(),
                            self.revision_path.clone(),
                            self.revision.clone(),
                        )
                        .await
                    }
                    None => Ok(()),
                }
            },
        );
        if let Err(error) = compacted {
            tracing::debug!(%error,session_id=%self.session_id,"leaving valid checkpoint for later compaction");
        }
        indexed
    }

    fn read(
        path: &Path,
        revision: &str,
        manifest: &[u8; 32],
    ) -> io::Result<Option<VerifiedCheckpoint>> {
        use std::io::Read;
        let mut current = Vec::new();
        history_log::open(path, false)?
            .take(revision.len() as u64 + 1)
            .read_to_end(&mut current)?;
        if current != revision.as_bytes() {
            return Ok(None);
        }
        let main = path.with_file_name("session.json");
        let mut raw = Vec::new();
        history_log::open(&main, false)?.read_to_end(&mut raw)?;
        let (bytes, compaction) = checkpoint_log::Compaction::decode_for_projection(raw)?;
        // A writer may have replaced Main and failed before advancing the
        // revision. Never index that later commit under the older marker.
        if <[u8; 32]>::from(Sha256::digest(&bytes)) != *manifest {
            return Ok(None);
        }
        let hydrated = history_log::hydrate(&main, bytes, usize::MAX)?;
        Ok(Some(VerifiedCheckpoint {
            session: Arc::new(control_main::full_session(&hydrated)?),
            compaction,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_projection_rejects_a_new_main_even_with_the_previous_revision() -> io::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let main = dir.path().join("session.json");
        let path = dir.path().join(SEARCH_INDEX_REVISION_FILE);
        std::fs::write(&path, "current")?;
        let mut session = Session::new("projection", "model");
        session.add_message(Message::user("initial"));
        let bytes = compact_main::serialize_main(&session)?;
        let digest = Sha256::digest(&bytes).into();
        std::fs::write(&main, bytes)?;
        assert!(CheckpointProjection::read(&path, "current", &digest)?.is_some());
        assert!(CheckpointProjection::read(&path, "stale", &digest)?.is_none());
        session.add_message(Message::user("no marker yet"));
        std::fs::write(&main, compact_main::serialize_main(&session)?)?;
        assert!(CheckpointProjection::read(&path, "current", &digest)?.is_none());
        Ok(())
    }
}
