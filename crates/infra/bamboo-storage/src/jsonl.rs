//! JSONL-based session storage implementation.
//!
//! Session metadata atomically commits the message and provider JSONL prefixes.
//!
//! # Storage Layout
//!
//! ```text
//! base_path/
//! ├── {session_id}.json
//! ├── {session_id}.messages-{generation}.jsonl
//! └── {session_id}.provider-{generation}.jsonl
//! ```
//!
//! # Usage
//!
//! ```rust,ignore
//! use bamboo_agent::agent::core::storage::jsonl::*;
//!
//! let storage = JsonlStorage::new("/path/to/bamboo-data-dir/sessions");
//! storage.init().await?;
//!
//! // Save session
//! storage.save_session(&session).await?;
//!
//! // Load session
//! let session = storage.load_session(&session_id).await?;
//! ```

use crate::v2::history_log;
use bamboo_domain::Session;
use bamboo_domain::Storage;
use std::path::{Path, PathBuf};
use tokio::fs;

/// JSONL-based session storage.
///
/// Stores session metadata as JSON.
///
/// # Fields
///
/// * `base_path` - Base directory for storing session files
///
/// # Example
///
/// ```rust,ignore
/// let storage = JsonlStorage::new("/path/to/bamboo-data-dir/sessions");
/// storage.init().await?;
///
/// storage.save_session(&session).await?;
/// ```
#[derive(Debug, Clone)]
pub struct JsonlStorage {
    /// Base directory for session files
    base_path: PathBuf,
}

impl JsonlStorage {
    /// Create a new JSONL storage instance.
    ///
    /// # Arguments
    ///
    /// * `base_path` - Directory to store session files
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let storage = JsonlStorage::new("/path/to/bamboo-data-dir/sessions");
    /// ```
    pub fn new(base_path: impl AsRef<Path>) -> Self {
        Self {
            base_path: base_path.as_ref().to_path_buf(),
        }
    }

    pub async fn init(&self) -> std::io::Result<()> {
        fs::create_dir_all(&self.base_path).await
    }

    pub async fn save_session(&self, session: &Session) -> std::io::Result<()> {
        let path = self.session_path(&session.id)?;
        let bytes = serde_json::to_vec(session)?;
        Self::locked(path, move |path| history_log::save_legacy(path, &bytes)).await
    }

    // Keep the writer alive across cancellation and serialize independent
    // stores before inspecting/truncating an uncommitted suffix.
    async fn locked<T: Send + 'static>(
        path: PathBuf,
        run: impl FnOnce(&Path) -> std::io::Result<T> + Send + 'static,
    ) -> std::io::Result<T> {
        tokio::task::spawn_blocking(move || {
            let guard = std::fs::File::options()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path.with_extension("history.lock"))?;
            fs2::FileExt::lock_exclusive(&guard)?;
            run(&path)
        })
        .await?
    }

    pub async fn load_session(&self, session_id: &str) -> std::io::Result<Option<Session>> {
        let path = self.session_path(session_id)?;
        if !fs::try_exists(&path).await? {
            return Ok(None);
        }
        Self::locked(path, |path| {
            let bytes = match std::fs::read(path) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                value => value?,
            };
            let mut session: Session =
                serde_json::from_slice(&history_log::hydrate(path, bytes, usize::MAX)?)?;
            session.clear_stale_root_token_budget();
            Ok(Some(session))
        })
        .await
    }

    pub async fn delete_session(&self, session_id: &str) -> std::io::Result<bool> {
        let path = self.session_path(session_id)?;
        if !fs::try_exists(&path).await? {
            return Ok(false);
        }
        Self::locked(path, history_log::delete_legacy).await
    }

    /// Resolve the on-disk path for a session, REJECTING any id that could escape
    /// `base_path` (path-separator or `..`). Without this, a `session_id` like
    /// `"../../etc/passwd"` would read/write outside the storage directory. Shares
    /// the same guard as `SessionStoreV2`. #31.
    fn session_path(&self, session_id: &str) -> std::io::Result<PathBuf> {
        crate::v2::validate_session_id(session_id)?;
        Ok(self.base_path.join(format!("{}.json", session_id)))
    }
}

#[async_trait::async_trait]
impl Storage for JsonlStorage {
    async fn save_session(&self, session: &Session) -> std::io::Result<()> {
        JsonlStorage::save_session(self, session).await
    }

    async fn load_session(&self, session_id: &str) -> std::io::Result<Option<Session>> {
        JsonlStorage::load_session(self, session_id).await
    }

    async fn delete_session(&self, session_id: &str) -> std::io::Result<bool> {
        JsonlStorage::delete_session(self, session_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use uuid::Uuid;

    async fn create_temp_storage() -> io::Result<(JsonlStorage, PathBuf)> {
        let temp_dir = std::env::temp_dir().join(format!("jsonl-storage-test-{}", Uuid::new_v4()));
        let storage = JsonlStorage::new(&temp_dir);
        storage.init().await?;
        Ok((storage, temp_dir))
    }

    #[tokio::test]
    async fn save_session_round_trips_and_leaves_no_temp_file() {
        // #35: save_session uses an atomic temp+rename write. Verify it round-trips
        // (complete write) and cleans up its temp file.
        let (storage, dir) = create_temp_storage().await.expect("temp storage");
        let session = Session::new("atomic-test", "model");
        storage.save_session(&session).await.expect("save");

        let loaded = storage
            .load_session("atomic-test")
            .await
            .expect("load")
            .expect("present");
        assert_eq!(loaded.id, "atomic-test");

        let has_temp = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| e.file_name().to_string_lossy().contains(".tmp."));
        assert!(!has_temp, "atomic write must not leave a temp file behind");
    }

    #[tokio::test]
    async fn rejects_path_traversal_session_ids() {
        let (storage, _dir) = create_temp_storage().await.expect("temp storage");

        // Ids that could escape base_path must be rejected on every path. #31.
        for bad in ["../escape", "../../etc/passwd", "a/b", "a\\b", "..", ""] {
            assert!(
                storage.load_session(bad).await.is_err(),
                "load_session must reject {bad:?}"
            );
            assert!(
                storage.delete_session(bad).await.is_err(),
                "delete_session must reject {bad:?}"
            );
        }

        // save_session validates its session.id too — a crafted id can't write
        // outside base_path.
        let evil = Session::new("../../escape", "model");
        assert!(
            storage.save_session(&evil).await.is_err(),
            "save_session must reject a traversal id"
        );

        // A valid id passes validation: it just doesn't exist yet -> Ok(None),
        // proving the guard rejects only traversal, not legitimate ids.
        assert!(matches!(
            storage.load_session("valid-session-123").await,
            Ok(None)
        ));
    }

    #[tokio::test]
    async fn test_init_creates_directory() -> io::Result<()> {
        let temp_dir = std::env::temp_dir().join(format!("jsonl-init-test-{}", Uuid::new_v4()));
        let storage = JsonlStorage::new(&temp_dir);

        assert!(!temp_dir.exists());
        storage.init().await?;
        assert!(temp_dir.exists());

        fs::remove_dir_all(temp_dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_save_and_load_session() -> io::Result<()> {
        let (storage, temp_dir) = create_temp_storage().await?;
        let session = Session::new("session-1", "test-model");

        storage.save_session(&session).await?;
        let loaded = storage.load_session(&session.id).await?;

        assert!(loaded.is_some());
        let loaded = loaded.unwrap();
        assert_eq!(loaded.id, session.id);
        assert_eq!(loaded.model, session.model);

        fs::remove_dir_all(temp_dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_load_session_returns_none_when_not_found() -> io::Result<()> {
        let (storage, temp_dir) = create_temp_storage().await?;

        let loaded = storage.load_session("nonexistent").await?;
        assert!(loaded.is_none());

        fs::remove_dir_all(temp_dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_session_removes_metadata_file() -> io::Result<()> {
        let (storage, temp_dir) = create_temp_storage().await?;
        let session = Session::new("session-1", "test-model");

        storage.save_session(&session).await?;

        assert!(storage.session_path(&session.id).unwrap().exists());

        let deleted = storage.delete_session(&session.id).await?;

        assert!(deleted);
        assert!(!storage.session_path(&session.id).unwrap().exists());

        fs::remove_dir_all(temp_dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_session_returns_false_when_files_do_not_exist() -> io::Result<()> {
        let (storage, temp_dir) = create_temp_storage().await?;

        let deleted = storage.delete_session("missing-session").await?;

        assert!(!deleted);

        fs::remove_dir_all(temp_dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_session_path_format() -> io::Result<()> {
        let temp_dir = std::env::temp_dir().join(format!("jsonl-path-test-{}", Uuid::new_v4()));
        fs::create_dir_all(&temp_dir).await?;
        let storage = JsonlStorage::new(&temp_dir);

        let session_path = storage.session_path("test-123").unwrap();

        assert_eq!(session_path.file_name().unwrap(), "test-123.json");

        fs::remove_dir_all(temp_dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_overwrite_existing_session() -> io::Result<()> {
        let (storage, temp_dir) = create_temp_storage().await?;

        let session1 = Session::new("session-1", "model-1");
        storage.save_session(&session1).await?;

        let session2 = Session::new("session-1", "model-2");
        storage.save_session(&session2).await?;

        let loaded = storage.load_session("session-1").await?.unwrap();
        assert_eq!(loaded.model, "model-2");

        fs::remove_dir_all(temp_dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_trait_implementation() -> io::Result<()> {
        let (storage, temp_dir) = create_temp_storage().await?;
        let trait_obj: &dyn Storage = &storage;

        let session = Session::new("session-1", "test-model");
        trait_obj.save_session(&session).await?;

        let loaded = trait_obj.load_session(&session.id).await?;
        assert!(loaded.is_some());

        let deleted = trait_obj.delete_session(&session.id).await?;
        assert!(deleted);

        fs::remove_dir_all(temp_dir).await?;
        Ok(())
    }
}
