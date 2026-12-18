//! Reuse an observation of Main after fully validating that exact file version.
//! Runtime state, lifetime and authority proofs are checked on every read.

use std::collections::VecDeque;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use bamboo_domain::Session;
use tokio::sync::OnceCell;

use super::history_log::{committed_version as file_version, CommittedVersion as FileVersion};
use super::recent_history::BoundedBytes;
use super::{validate_session_id, SessionStoreV2};

const MAX_STATUS_ENTRIES: usize = 64;
const MAX_STATUS_BYTES: usize = 128 * 1024;

#[derive(Default)]
struct StatusCache(Mutex<VecDeque<(PathBuf, Arc<StatusEntry>)>>);

struct StatusEntry {
    version: FileVersion,
    control: OnceCell<Option<Box<[u8]>>>,
}

static VERIFIED_MAIN: LazyLock<StatusCache> = LazyLock::new(StatusCache::default);

impl StatusCache {
    fn entry(&self, path: &Path, version: FileVersion) -> Arc<StatusEntry> {
        let mut entries = self.0.lock().unwrap();
        let existing = entries
            .iter()
            .position(|(key, _)| key == path)
            .and_then(|index| entries.remove(index));
        if let Some((key, entry)) = existing.filter(|(_, entry)| entry.version == version) {
            entries.push_back((key, entry.clone()));
            return entry;
        }
        let entry = Arc::new(StatusEntry {
            version,
            control: OnceCell::new(),
        });
        entries.push_back((path.to_path_buf(), entry.clone()));
        if entries.len() > MAX_STATUS_ENTRIES {
            entries.pop_front();
        }
        entry
    }
}

impl SessionStoreV2 {
    pub(super) async fn read_session_status(&self, id: &str) -> io::Result<Option<Session>> {
        validate_session_id(id)?;
        let path = self.session_json_path(id).await?;
        let version = match path.as_deref() {
            Some(path) => file_version(path).await,
            None => None,
        };
        let (Some(path), Some(version)) = (path, version) else {
            let _task = self.lock_runtime_task_sidecar_shared().await?;
            return self.load_session_unlocked(id).await;
        };

        // Main bytes can be validated without holding the profile gate. The
        // observation cannot be used before journal and identity validation.
        let entry = VERIFIED_MAIN.entry(&path, version);
        let control = entry
            .control
            .get_or_try_init(|| async {
                let (mut main, _) = Self::load_session_main_at(&path).await?;
                // A pending permission occurrence can depend on a Main tool
                // message to distinguish it from an earlier reused call ID.
                if main.pending_question.is_some() {
                    return Ok(None);
                }
                main.messages = Vec::new();
                main.provider_transcript = Default::default();
                let mut bytes = BoundedBytes::new(MAX_STATUS_BYTES);
                Ok::<_, io::Error>(
                    serde_json::to_writer(&mut bytes, &main)
                        .ok()
                        .map(|_| bytes.into_boxed_slice()),
                )
            })
            .await;
        let _task = self.lock_runtime_task_sidecar_shared().await?;
        if self.session_json_path(id).await?.as_deref() != Some(path.as_path()) {
            return self.load_session_unlocked(id).await;
        }
        let observed = match control {
            Ok(Some(bytes)) => {
                let main = serde_json::from_slice(bytes).map_err(io::Error::other)?;
                self.finish_session_read(id, main).await
            }
            Ok(None) => return self.load_session_unlocked(id).await,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return self.load_session_unlocked(id).await;
            }
            Err(error) => Err(error),
        };
        // Full saves and resets can race a status read. Fall back to the
        // canonical loader if the Main read and checked overlay could span
        // different versions, even when that overlay reported an error.
        if file_version(&path).await == Some(version) {
            observed
        } else {
            self.load_session_unlocked(id).await
        }
    }
}

#[cfg(test)]
mod tests {
    use bamboo_domain::{Message, Storage};

    use super::*;

    #[tokio::test]
    async fn session_status_keeps_current_runtime_and_rejects_a_replaced_main() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let id = "status-cache";
        let mut source = Session::new(id, "model");
        source.add_message(Message::user("x".repeat(MAX_STATUS_BYTES * 2)));
        store.save_session(&source).await?;
        let path = store.session_json_path(id).await?.unwrap();
        let version = file_version(&path).await.unwrap();
        let (detail, compaction) =
            tokio::try_join!(store.load_session_status(id), store.load_session_status(id))?;
        assert!(detail.unwrap().messages.is_empty());
        assert!(compaction.unwrap().messages.is_empty());
        let observation = VERIFIED_MAIN.entry(&path, version);
        assert!(observation.control.get().is_some_and(Option::is_some));

        let mut runtime = store.load_runtime_control_plane(id).await?.unwrap();
        runtime
            .metadata
            .insert("status-test".into(), "fresh".into());
        store.save_runtime_state(&runtime).await?;
        let status = store.load_session_status(id).await?.unwrap();
        let complete = store.load_session(id).await?.unwrap();
        assert_eq!(status.metadata, complete.metadata);
        assert_eq!(status.metadata["status-test"], "fresh");
        assert_eq!(status.session_version, complete.session_version);
        assert!(status.messages.is_empty());
        assert_eq!(complete.messages.len(), 1);
        assert_eq!(file_version(&path).await, Some(version));
        assert!(Arc::ptr_eq(
            &VERIFIED_MAIN.entry(&path, version),
            &observation
        ));

        // Valid JSON with an invalid transcript must not be hidden by the
        // previously certified Main observation.
        let mut replacement = serde_json::to_value(&complete)?;
        replacement["messages"] = serde_json::json!([{"role": "invalid-role"}]);
        super::super::durable_atomic_write(&path, &serde_json::to_vec(&replacement)?).await?;
        assert!(store.load_session_status(id).await.is_err());
        Ok(())
    }
}
