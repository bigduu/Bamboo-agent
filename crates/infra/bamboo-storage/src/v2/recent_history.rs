//! Process-local copy of a bounded visible tail from the committed Main file.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use bamboo_domain::session::history::{
    history_page_start, is_hidden_from_ui, HistoryScope, SessionHistoryWindow,
    RECENT_HISTORY_MESSAGE_LIMIT,
};
use bamboo_domain::{Message, Session};

use super::compact_main::CompactMainAuthority;
use super::history_log::{committed_version, CommittedVersion};
use super::projected_main::{ProjectedMain, View};
use super::{validate_session_id, SessionStoreV2};

const MAX_SESSION_CACHE_BYTES: usize = 2 * 1024 * 1024;
const MAX_HISTORY_CACHE_BYTES: usize = 16 * 1024 * 1024;
const MAX_CACHED_SESSIONS: usize = 64;

// Each Store verifies its own canonical path, lifetime, sidecar and proof.
// All Stores share one process-local budget.
static RECENT_HISTORY: LazyLock<RecentHistoryCache> = LazyLock::new(RecentHistoryCache::default);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct FileVersion {
    volume: u64,
    file_id: [u8; 16],
    pub(super) len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl FileVersion {
    // macOS readers register a sticky vnode watch before validating Main.
    pub(super) fn can_cache_main(&self) -> bool {
        cfg!(target_os = "macos") || self.settled_for_control_cache()
    }

    // An in-place edit can share the previous timestamp within a filesystem
    // clock tick. Only retain authority input after that tick has passed.
    pub(super) fn settled_for_control_cache(&self) -> bool {
        #[cfg(unix)]
        {
            let (seconds, nanos) = self.changed;
            nanos != 0 && chrono::Utc::now().timestamp().saturating_sub(seconds) > 1
        }
        #[cfg(not(unix))]
        {
            // Do not retain an open canonical Main across Windows replacements.
            false
        }
    }
}

#[cfg(unix)]
pub(super) async fn file_version(path: &Path) -> Option<FileVersion> {
    version_from_metadata(&tokio::fs::symlink_metadata(path).await.ok()?)
}

#[cfg(unix)]
pub(super) fn opened_file_version(file: &std::fs::File) -> Option<FileVersion> {
    version_from_metadata(&file.metadata().ok()?)
}

#[cfg(unix)]
fn version_from_metadata(metadata: &std::fs::Metadata) -> Option<FileVersion> {
    use std::os::unix::fs::MetadataExt;
    metadata.is_file().then(|| FileVersion {
        volume: metadata.dev(),
        file_id: u128::from(metadata.ino()).to_le_bytes(),
        len: metadata.len(),
        modified: (metadata.mtime(), metadata.mtime_nsec()),
        changed: (metadata.ctime(), metadata.ctime_nsec()),
    })
}

#[cfg(windows)]
pub(super) async fn file_version(path: &Path) -> Option<FileVersion> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .ok()?;
        opened_file_version(&file)
    })
    .await
    .ok()
    .flatten()
}

#[cfg(windows)]
pub(super) fn opened_file_version(file: &std::fs::File) -> Option<FileVersion> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        FileBasicInfo, FileIdInfo, GetFileInformationByHandleEx, FILE_ATTRIBUTE_REPARSE_POINT,
        FILE_BASIC_INFO, FILE_ID_INFO,
    };

    let metadata = file.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }
    let mut identity = FILE_ID_INFO::default();
    let mut times = FILE_BASIC_INFO::default();
    // The handle is live and each output buffer matches its information class.
    let (identity_ok, times_ok) = unsafe {
        (
            GetFileInformationByHandleEx(
                file.as_raw_handle().cast(),
                FileIdInfo,
                (&mut identity as *mut FILE_ID_INFO).cast(),
                size_of::<FILE_ID_INFO>() as u32,
            ),
            GetFileInformationByHandleEx(
                file.as_raw_handle().cast(),
                FileBasicInfo,
                (&mut times as *mut FILE_BASIC_INFO).cast(),
                size_of::<FILE_BASIC_INFO>() as u32,
            ),
        )
    };
    if identity_ok == 0 || times_ok == 0 || times.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        return None;
    }
    Some(FileVersion {
        volume: identity.VolumeSerialNumber,
        file_id: identity.FileId.Identifier,
        len: metadata.len(),
        modified: (times.LastWriteTime, 0),
        changed: (times.ChangeTime, 0),
    })
}

#[cfg(not(any(unix, windows)))]
pub(super) async fn file_version(_path: &Path) -> Option<FileVersion> {
    None
}

#[cfg(not(any(unix, windows)))]
pub(super) fn opened_file_version(_file: &std::fs::File) -> Option<FileVersion> {
    None
}

pub(super) struct BoundedBytes {
    bytes: Vec<u8>,
    limit: usize,
}

impl BoundedBytes {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }

    pub(super) fn into_boxed_slice(self) -> Box<[u8]> {
        self.bytes.into_boxed_slice()
    }
}

impl Write for BoundedBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::other("history window exceeds its byte budget"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Store encoded bytes so the byte accounting includes arbitrary metadata and
/// tool results without holding a much larger deserialized Session.
#[derive(Debug)]
struct CachedHistory {
    version: CommittedVersion,
    authority: Box<[u8]>,
    messages: Box<[u8]>,
    total_message_count: usize,
}

impl CachedHistory {
    fn new(
        version: CommittedVersion,
        authority: &CompactMainAuthority,
        messages: &[impl serde::Serialize],
        total_message_count: usize,
    ) -> Option<Self> {
        let authority = serde_json::to_vec(authority).ok()?.into_boxed_slice();
        let mut encoded = BoundedBytes::new(MAX_SESSION_CACHE_BYTES.checked_sub(authority.len())?);
        serde_json::to_writer(&mut encoded, messages).ok()?;
        Some(Self {
            version,
            authority,
            messages: encoded.into_boxed_slice(),
            total_message_count,
        })
    }

    fn bytes(&self) -> usize {
        self.authority.len() + self.messages.len()
    }

    fn authority_session(&self) -> io::Result<Session> {
        serde_json::from_slice::<CompactMainAuthority>(&self.authority)
            .map(CompactMainAuthority::into_snapshot_session)
            .map_err(io::Error::other)
    }

    fn window(&self, runtime: Session) -> io::Result<SessionHistoryWindow> {
        Ok(SessionHistoryWindow {
            scope: HistoryScope::from(&runtime),
            messages: serde_json::from_slice(&self.messages).map_err(io::Error::other)?,
            total_message_count: self.total_message_count,
            compression_events: runtime.compression_events,
            metadata: runtime.metadata,
        })
    }
}

#[derive(Debug, Default)]
struct CacheState {
    sessions: VecDeque<(PathBuf, Arc<CachedHistory>)>,
    bytes: usize,
}

#[derive(Debug, Default)]
struct RecentHistoryCache {
    state: Mutex<CacheState>,
}

impl RecentHistoryCache {
    fn contains(&self, path: &Path) -> bool {
        self.state
            .lock()
            .unwrap()
            .sessions
            .iter()
            .any(|(key, _)| key == path)
    }

    fn get(&self, path: &Path, version: CommittedVersion) -> Option<Arc<CachedHistory>> {
        let mut state = self.state.lock().unwrap();
        let index = state.sessions.iter().position(|(key, _)| key == path)?;
        let (key, cached) = state.sessions.remove(index)?;
        if cached.version != version {
            state.bytes -= cached.bytes();
            return None;
        }
        state.sessions.push_back((key, cached.clone()));
        Some(cached)
    }

    fn put(&self, path: &Path, cached: Option<CachedHistory>) {
        let mut state = self.state.lock().unwrap();
        if let Some(index) = state.sessions.iter().position(|(key, _)| key == path) {
            if let Some((_, previous)) = state.sessions.remove(index) {
                state.bytes -= previous.bytes();
            }
        }
        if let Some(cached) = cached {
            state.bytes += cached.bytes();
            state
                .sessions
                .push_back((path.to_path_buf(), Arc::new(cached)));
            while state.bytes > MAX_HISTORY_CACHE_BYTES
                || state.sessions.len() > MAX_CACHED_SESSIONS
            {
                let (_, oldest) = state.sessions.pop_front().expect("cache is over its bound");
                state.bytes -= oldest.bytes();
            }
        }
    }
}

/// Running checkpoints can change Main and both history streams. Retire a
/// previously viewed tail without rereading or serializing it on the writer.
/// The next reader obtains a versioned tail using the normal guarded read.
pub(super) fn invalidate(path: &Path) {
    RECENT_HISTORY.put(path, None);
}

impl SessionStoreV2 {
    /// Typical full saves already own the physical Session writer guard and
    /// have committed both canonical files. Refresh only previously read tails.
    pub(super) async fn publish_recent_history(&self, path: &Path, session: &Session) {
        if !RECENT_HISTORY.contains(path) {
            return;
        }
        let cached = match (
            committed_version(path).await,
            CompactMainAuthority::from_session(session),
        ) {
            (Some(version), Ok(authority)) => {
                let visible: Vec<&Message> = session
                    .messages
                    .iter()
                    .filter(|message| !is_hidden_from_ui(message))
                    .collect();
                let start =
                    history_page_start(&visible, visible.len(), RECENT_HISTORY_MESSAGE_LIMIT);
                CachedHistory::new(version, &authority, &visible[start..], visible.len())
            }
            _ => None,
        };
        RECENT_HISTORY.put(path, cached);
    }

    pub(super) async fn read_recent_history(
        &self,
        id: &str,
    ) -> io::Result<Option<SessionHistoryWindow>> {
        validate_session_id(id)?;
        let mut prefetched = None;
        let mut waited_for_session = false;
        loop {
            let lifecycle = self.lock_session_lifecycle_shared().await?;
            let task = self.lock_runtime_task_sidecar_shared().await?;
            // Unknown GET targets must not create persistent per-Session locks.
            let Some(indexed_path) = self.session_json_path(id).await? else {
                self.ensure_no_unindexed_root(id).await?;
                return Ok(None);
            };
            let writer = match self.try_acquire_session_maintenance_lock(id).await {
                Ok(guard) => guard,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock && !waited_for_session => {
                    // An unrelated profile writer can proceed while we wait
                    // for this Session. Reacquire in the normal lock order.
                    drop((task, lifecycle));
                    drop(self.acquire_session_maintenance_lock(id).await?);
                    waited_for_session = true;
                    continue;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    // If another writer slipped in, retain the original FIFO
                    // acquisition to make progress under sustained contention.
                    self.acquire_session_maintenance_lock(id).await?
                }
                Err(error) => return Err(error),
            };
            let Some(path) = self.session_json_path(id).await? else {
                RECENT_HISTORY.put(&indexed_path, None);
                self.ensure_no_unindexed_root(id).await?;
                return Ok(None);
            };
            let version = committed_version(&path).await;
            if let Some(cached) = version.and_then(|version| RECENT_HISTORY.get(&path, version)) {
                let main = cached.authority_session()?;
                if !self.session_lifetime_is_live(&main).await? {
                    RECENT_HISTORY.put(&path, None);
                    return Ok(None);
                }
                if let Some(runtime) = self.read_checked_runtime_sidecar(id, &main).await? {
                    if committed_version(&path).await == version {
                        drop((writer, task, lifecycle));
                        return cached.window(runtime).map(Some);
                    }
                }
            }

            let loaded = match (version, prefetched.take()) {
                (Some(version), None) => {
                    // Deserialize the immutable file version away from all
                    // authority gates. Recheck placement and the exact file
                    // stamp under the original guards before using its bytes.
                    drop((writer, task, lifecycle));
                    let loaded = self.read_uncached_history_main(&path).await;
                    prefetched = Some((path, version, loaded));
                    continue;
                }
                (Some(version), Some((source_path, source_version, result)))
                    if source_path == path && source_version == version =>
                {
                    result
                }
                // Replacement during the read, or an unavailable file stamp:
                // finish with the original guarded path.
                _ => self.read_uncached_history_main(&path).await,
            };
            let (projected, authority) = match loaded {
                Ok(result) => result,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    RECENT_HISTORY.put(&path, None);
                    self.ensure_no_unindexed_root(id).await?;
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            let main = projected.session;
            let authority = authority.or_else(|| CompactMainAuthority::from_session(&main).ok());
            let Some((session, projection)) = self
                .finish_session_read_with(id, main, Some((projected.visible_count, authority)))
                .await?
            else {
                RECENT_HISTORY.put(&path, None);
                return Ok(None);
            };
            drop((writer, task, lifecycle));
            let mut window =
                SessionHistoryWindow::from_session(session, RECENT_HISTORY_MESSAGE_LIMIT);
            let Some((count, authority)) = projection else {
                return Ok(Some(window));
            };
            window.total_message_count = count;
            if let (Some(version), Some(authority)) = (version, authority) {
                let cached = CachedHistory::new(
                    version,
                    &authority,
                    &window.messages,
                    window.total_message_count,
                );
                if committed_version(&path).await == Some(version) {
                    RECENT_HISTORY.put(&path, cached);
                }
            }
            return Ok(Some(window));
        }
    }

    async fn read_uncached_history_main(
        &self,
        path: &Path,
    ) -> io::Result<(ProjectedMain, Option<CompactMainAuthority>)> {
        #[cfg(test)]
        self.recent_history_cold_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self::read_validated_main(path, |raw| View::Recent.decode(raw)).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use bamboo_domain::storage::Storage;

    use super::*;

    #[cfg(unix)]
    #[test]
    fn main_cache_requires_a_watch_or_a_settled_fine_grained_change_time() -> io::Result<()> {
        let file = tempfile::tempfile()?;
        let mut version = opened_file_version(&file).unwrap();
        let old = chrono::Utc::now().timestamp() - 10;
        version.changed = (old, 0);
        assert_eq!(version.can_cache_main(), cfg!(target_os = "macos"));
        version.changed = (old + 3600, 1);
        assert_eq!(version.can_cache_main(), cfg!(target_os = "macos"));
        version.changed = (old, 1);
        assert!(version.can_cache_main());
        Ok(())
    }

    #[tokio::test]
    async fn recent_history_leaves_profile_gate_free_while_waiting_for_a_session() -> io::Result<()>
    {
        use std::time::Duration;

        let home = tempfile::tempdir()?;
        let store = Arc::new(SessionStoreV2::new(home.path().to_path_buf()).await?);
        let id = "busy-recent-history";
        let mut session = Session::new(id, "model");
        session.add_message(Message::user("before"));
        store.save_session(&session).await?;
        let held = store.acquire_session_maintenance_lock(id).await?;
        let queue = store.session_write_locks.get(id).unwrap().value().clone();
        let held_refs = Arc::strong_count(&queue);
        let reader = tokio::spawn({
            let store = store.clone();
            async move { store.load_recent_session_history(id).await }
        });
        let deadline = Duration::from_secs(3);
        tokio::time::timeout(deadline, async {
            while Arc::strong_count(&queue) <= held_refs {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recent reader reached the contended Session");

        tokio::time::timeout(
            deadline,
            store.save_session(&Session::new("independent-root-birth", "model")),
        )
        .await
        .expect("an unrelated Root can acquire its exclusive lifecycle gate")?;
        assert!(!reader.is_finished());
        drop(held);
        let window = reader.await.unwrap()?.unwrap();
        assert_eq!(window.messages[0].content, "before");
        Ok(())
    }

    #[tokio::test]
    async fn recent_history_uses_durable_saves_and_invalidates_across_stores() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        assert!(store
            .load_recent_session_history("absent-history")
            .await?
            .is_none());
        assert!(!store.session_write_lock_path("absent-history").exists());

        let id = "recent-history";
        let mut draft = Session::new(id, "model");
        for index in 0..2_101 {
            draft.add_message(Message::user(format!("original {index}")));
        }
        let mut hidden = Message::user("internal-only");
        hidden.metadata = Some(serde_json::json!({"hidden_from_ui": true}));
        draft.add_message(hidden);
        store.save_session(&draft).await?;

        let cold_reads = &store.recent_history_cold_reads;
        let first = store.load_recent_session_history(id).await?.unwrap();
        assert_eq!(first.total_message_count, 2_101);
        assert_eq!(first.messages.len(), RECENT_HISTORY_MESSAGE_LIMIT);
        assert_eq!(first.messages.last().unwrap().content, "original 2100");
        assert_eq!(cold_reads.load(Ordering::Relaxed), 1);
        let second = store.load_recent_session_history(id).await?.unwrap();
        assert_eq!(second.messages[0].id, first.messages[0].id);
        assert_eq!(cold_reads.load(Ordering::Relaxed), 1);

        let mut committed = store.load_session(id).await?.unwrap();
        committed.messages[2_100].compressed = true;
        committed.add_message(Message::assistant("locally committed", None));
        store.save_session(&committed).await?;
        let refreshed = store.load_recent_session_history(id).await?.unwrap();
        assert_eq!(refreshed.total_message_count, 2_102);
        assert!(refreshed.messages[98].compressed);
        assert_eq!(refreshed.messages[98].content, "original 2100");
        assert_eq!(refreshed.messages[99].content, "locally committed");
        assert_eq!(cold_reads.load(Ordering::Relaxed), 1);

        let mut runtime = store.load_runtime_control_plane(id).await?.unwrap();
        runtime
            .metadata
            .insert("goal.state".into(), "{\"status\":\"active\"}".into());
        store.save_runtime_state(&runtime).await?;
        let with_runtime = store.load_recent_session_history(id).await?.unwrap();
        assert_eq!(
            with_runtime.metadata["goal.state"],
            "{\"status\":\"active\"}"
        );
        assert_eq!(cold_reads.load(Ordering::Relaxed), 1);

        let second_store = SessionStoreV2::new(home.path().to_path_buf()).await?;
        let mut external = second_store.load_session(id).await?.unwrap();
        external.add_message(Message::assistant("externally committed", None));
        second_store.save_session(&external).await?;
        let reloaded = store.load_recent_session_history(id).await?.unwrap();
        assert_eq!(reloaded.total_message_count, 2_103);
        assert_eq!(
            reloaded.messages.last().unwrap().content,
            "externally committed"
        );
        assert_eq!(cold_reads.load(Ordering::Relaxed), 1);

        // Simulate an independent process applying Main without having access
        // to this process-local cache. The old stamp must fail its comparison.
        external.add_message(Message::assistant("new Main outside the cache", None));
        let main = store.session_json_path(id).await?.unwrap();
        super::super::durable_atomic_write(
            &main,
            &super::super::compact_main::serialize_main(&external)?,
        )
        .await?;
        let reloaded = store.load_recent_session_history(id).await?.unwrap();
        assert_eq!(reloaded.total_message_count, 2_104);
        assert_eq!(
            reloaded.messages.last().unwrap().content,
            "new Main outside the cache"
        );
        assert_eq!(cold_reads.load(Ordering::Relaxed), 2);

        let runtime_path = store.runtime_json_path(id).await?.unwrap();
        tokio::fs::write(runtime_path, b"{ incomplete runtime").await?;
        let error = match store.load_recent_session_history(id).await {
            Err(error) => error,
            Ok(_) => panic!("cached Root history must require current runtime authority"),
        };
        assert!(error
            .get_ref()
            .unwrap()
            .is::<bamboo_domain::SessionAuthorityConflict>());
        assert_eq!(cold_reads.load(Ordering::Relaxed), 2);
        Ok(())
    }

    #[test]
    fn recent_history_bounds_bytes_and_evicts_oldest_entries() {
        let version = FileVersion {
            volume: 0,
            file_id: [0; 16],
            len: 0,
            modified: (0, 0),
            changed: (0, 0),
        };
        let authority =
            CompactMainAuthority::from_session(&Session::new("cache", "model")).unwrap();
        let large = Message::user("x".repeat(MAX_SESSION_CACHE_BYTES));
        let version = (version, [None; 2]);
        assert!(CachedHistory::new(version, &authority, &[large], 1).is_none());

        let cache = RecentHistoryCache::default();
        let capacity = MAX_HISTORY_CACHE_BYTES / MAX_SESSION_CACHE_BYTES;
        for index in 0..=capacity {
            cache.put(
                Path::new(&index.to_string()),
                Some(CachedHistory {
                    version,
                    authority: Box::new([]),
                    messages: vec![0; MAX_SESSION_CACHE_BYTES].into_boxed_slice(),
                    total_message_count: 1,
                }),
            );
        }
        assert!(!cache.contains(Path::new("0")));
        assert!(cache.contains(Path::new(&capacity.to_string())));
        let state = cache.state.lock().unwrap();
        assert_eq!(state.sessions.len(), capacity);
        assert_eq!(state.bytes, MAX_HISTORY_CACHE_BYTES);
    }
}
