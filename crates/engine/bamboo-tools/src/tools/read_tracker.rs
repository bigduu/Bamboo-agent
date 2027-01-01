use bamboo_agent_core::ToolError;
use bamboo_domain::io_error::{invalid_data, invalid_input};
use dashmap::DashMap;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::ffi::OsString;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use tokio::sync::Mutex;
#[cfg(test)]
use tokio::sync::Notify;

/// An absent process-local baseline can follow a worker restart, cache eviction,
/// or a first mutation in this session. Callers can use the same diagnostic
/// when adding context from a previously recorded Read.
pub fn missing_snapshot_error() -> bamboo_agent_core::ToolError {
    bamboo_agent_core::ToolError::execution("No current Read snapshot for this file in this session. Call Read on the file in this session, then retry the change.")
}

/// Write observed an existing target before checking the live baseline.
pub fn missing_overwrite_snapshot_error() -> ToolError {
    ToolError::execution("Write found an existing file at this path. This worker needs a current snapshot before replacing it. Call Read in this session to review the contents first.")
}

const MAX_TRACKED_SESSIONS: usize = 2_000;
const STABLE_READ_ATTEMPTS: usize = 3;
pub(crate) const MAX_TRACKED_FILE_SIZE: u64 = 10 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadState {
    Unread,
    Stale,
    Fresh,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileSnapshot {
    size_bytes: u64,
    modified_ns: Option<u128>,
    content_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TrackedSnapshot {
    Present(FileSnapshot),
    Missing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TrackedEntry {
    generation: u64,
    snapshot: TrackedSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BaselineAdvance {
    Advanced,
    AlreadyCurrent,
    Untracked,
}

#[derive(Debug, Clone)]
pub(crate) struct MutationSlot {
    session_id: String,
    normalized_path: String,
    session_reads: Arc<Mutex<SessionReads>>,
    generation: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct StableFileRead {
    bytes: Vec<u8>,
    snapshot: FileSnapshot,
}

impl StableFileRead {
    pub(super) fn from_bytes(metadata: &std::fs::Metadata, bytes: Vec<u8>) -> Self {
        Self {
            snapshot: snapshot_from_bytes(metadata, &bytes),
            bytes,
        }
    }

    pub(super) fn matches_metadata(&self, metadata: &std::fs::Metadata) -> bool {
        metadata.is_file()
            && metadata.len() == self.snapshot.size_bytes
            && modified_ns(metadata) == self.snapshot.modified_ns
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Debug, Default)]
struct SessionReads {
    files: HashMap<String, TrackedEntry>,
    next_generation: u64,
    last_touched: Option<Instant>,
}

impl SessionReads {
    fn store(&mut self, path: String, snapshot: TrackedSnapshot) {
        self.next_generation = self.next_generation.checked_add(1).unwrap_or(1);
        self.files.insert(
            path,
            TrackedEntry {
                generation: self.next_generation,
                snapshot,
            },
        );
    }
}

fn tracker() -> &'static DashMap<String, Arc<Mutex<SessionReads>>> {
    static TRACKER: OnceLock<DashMap<String, Arc<Mutex<SessionReads>>>> = OnceLock::new();
    TRACKER.get_or_init(DashMap::new)
}

pub(crate) async fn normalize_path(path: &str) -> String {
    let original = PathBuf::from(path);
    if let Ok(canonical) = tokio::fs::canonicalize(&original).await {
        return canonical.to_string_lossy().into_owned();
    }

    // A missing target cannot itself be canonicalized. Canonicalize the nearest
    // existing ancestor and append the unresolved suffix so the key is stable
    // before and after creation (notably `/tmp` -> `/private/tmp` on macOS).
    let mut ancestor: &Path = &original;
    let mut suffix: Vec<OsString> = Vec::new();
    loop {
        if let Ok(canonical) = tokio::fs::canonicalize(ancestor).await {
            let mut normalized = canonical;
            for component in suffix.iter().rev() {
                normalized.push(component);
            }
            return normalized.to_string_lossy().into_owned();
        }

        let Some(name) = ancestor.file_name() else {
            break;
        };
        suffix.push(name.to_os_string());
        let Some(parent) = ancestor.parent() else {
            break;
        };
        ancestor = parent;
    }

    original.to_string_lossy().into_owned()
}

fn modified_ns(metadata: &std::fs::Metadata) -> Option<u128> {
    metadata
        .modified()
        .ok()
        .and_then(|value| value.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos())
}

pub(super) fn metadata_matches(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    left.len() == right.len()
        && left.file_type() == right.file_type()
        && modified_ns(left) == modified_ns(right)
}

fn snapshot_from_bytes(metadata: &std::fs::Metadata, bytes: &[u8]) -> FileSnapshot {
    let content_digest = Sha256::digest(bytes).into();

    FileSnapshot {
        size_bytes: metadata.len(),
        modified_ns: modified_ns(metadata),
        content_digest,
    }
}

fn tracked_size_error(max_bytes: u64) -> io::Error {
    invalid_data(format!(
        "file exceeds maximum tracked size of {max_bytes} bytes"
    ))
}

fn read_bounded(path: &str, expected_size: usize, max_bytes: u64) -> io::Result<Vec<u8>> {
    let file = std::fs::File::open(path)?;
    let mut reader = file.take(max_bytes.saturating_add(1));
    let mut bytes = Vec::with_capacity(expected_size);
    reader.read_to_end(&mut bytes)?;

    if bytes.len() as u64 > max_bytes {
        return Err(tracked_size_error(max_bytes));
    }

    Ok(bytes)
}

pub(super) fn matches_bounded(path: &str, expected: &[u8], max_bytes: u64) -> io::Result<bool> {
    let mut reader = std::fs::File::open(path)?.take(max_bytes.saturating_add(1));
    let mut buffer = [0; 64 * 1024];
    let mut offset = 0;
    let mut matches = true;
    loop {
        let read = match reader.read(&mut buffer) {
            Ok(0) => return Ok(matches && offset == expected.len()),
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        let end = offset + read;
        if end as u64 > max_bytes {
            return Err(tracked_size_error(max_bytes));
        }
        // Finish the bounded read so later I/O errors and oversized files
        // surface even after a content mismatch.
        matches &= expected.get(offset..end) == Some(&buffer[..read]);
        offset = end;
    }
}

/// Read one coherent version of a path.
///
/// Metadata-only checks miss same-size rewrites and a single `metadata -> read`
/// sequence can pair bytes from one version with metadata from another. Two
/// byte-identical reads bracketed by unchanged metadata give the tracker a
/// content-backed baseline. A writer can still arrive after this function
/// returns; that is safe because the next validation compares both metadata and
/// the digest and rejects the now-stale baseline.
pub(crate) async fn stable_read(path: &str) -> io::Result<StableFileRead> {
    stable_read_with_limit(path, MAX_TRACKED_FILE_SIZE).await
}

async fn stable_read_with_limit(path: &str, max_bytes: u64) -> io::Result<StableFileRead> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || capture_stable_file(&path, max_bytes))
        .await
        .map_err(io::Error::other)?
}

fn capture_stable_file(path: &str, max_bytes: u64) -> io::Result<StableFileRead> {
    for _ in 0..STABLE_READ_ATTEMPTS {
        let before = std::fs::metadata(path)?;
        if !before.is_file() {
            return Err(invalid_input("tracked path is not a regular file"));
        }
        if before.len() > max_bytes {
            return Err(tracked_size_error(max_bytes));
        }

        let first = read_bounded(path, before.len() as usize, max_bytes)?;
        let middle = std::fs::metadata(path)?;
        if !metadata_matches(&before, &middle) || first.len() as u64 != middle.len() {
            continue;
        }

        let matches = matches_bounded(path, &first, max_bytes)?;
        let after = std::fs::metadata(path)?;
        if matches && metadata_matches(&middle, &after) {
            return Ok(StableFileRead::from_bytes(&after, first));
        }
    }

    Err(io::Error::other(
        "file changed while a stable snapshot was being captured",
    ))
}

async fn cleanup_if_needed() {
    let map = tracker();
    if map.len() <= MAX_TRACKED_SESSIONS {
        return;
    }

    let mut oldest: Option<(String, Instant)> = None;
    for entry in map.iter() {
        let key = entry.key().clone();
        let session = entry.value().clone();
        let touched = session.lock().await.last_touched.unwrap_or(Instant::now());
        match oldest {
            Some((_, ts)) if touched >= ts => {}
            _ => oldest = Some((key, touched)),
        }
    }

    if let Some((key, _)) = oldest {
        map.remove(&key);
    }
}

async fn store_snapshot(session_id: &str, path: &str, snapshot: TrackedSnapshot) {
    let normalized = normalize_path(path).await;
    let entry = tracker()
        .entry(session_id.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(SessionReads::default())))
        .clone();

    {
        let mut guard = entry.lock().await;
        guard.last_touched = Some(Instant::now());
        guard.store(normalized, snapshot);
    }

    cleanup_if_needed().await;
}

pub(crate) async fn mark_stable_read(session_id: &str, path: &str, stable: &StableFileRead) {
    store_snapshot(
        session_id,
        path,
        TrackedSnapshot::Present(stable.snapshot.clone()),
    )
    .await;
}

pub async fn mark_read(session_id: &str, path: &str) -> io::Result<()> {
    let snapshot = match stable_read(path).await {
        Ok(stable) => TrackedSnapshot::Present(stable.snapshot),
        Err(error) if error.kind() == io::ErrorKind::NotFound => TrackedSnapshot::Missing,
        Err(error) => return Err(error),
    };
    store_snapshot(session_id, path, snapshot).await;
    Ok(())
}

pub async fn has_read(session_id: &str, path: &str) -> bool {
    let normalized = normalize_path(path).await;
    let Some(entry) = tracker().get(session_id).map(|value| value.clone()) else {
        return false;
    };

    let mut guard = entry.lock().await;
    guard.last_touched = Some(Instant::now());
    guard.files.contains_key(&normalized)
}

pub async fn read_state(session_id: &str, path: &str) -> ReadState {
    match read_if_fresh(session_id, path).await {
        Ok(_) => ReadState::Fresh,
        Err(state) => state,
    }
}

pub(super) async fn require_fresh_read(
    session_id: &str,
    path: &str,
    operation: &str,
    missing: fn() -> ToolError,
) -> Result<(Vec<u8>, MutationSlot), ToolError> {
    read_if_fresh(session_id, path)
        .await
        .map_err(|state| match state {
            ReadState::Unread => missing(),
            ReadState::Stale => ToolError::execution(format!(
                "Target file changed after last Read; call Read again before {operation}"
            )),
            ReadState::Fresh => unreachable!("Fresh is returned as a validated read"),
        })
}

async fn read_if_fresh(session_id: &str, path: &str) -> Result<(Vec<u8>, MutationSlot), ReadState> {
    let normalized = normalize_path(path).await;
    let Some(entry) = tracker().get(session_id).map(|value| value.clone()) else {
        return Err(ReadState::Unread);
    };

    let baseline = {
        let mut guard = entry.lock().await;
        guard.last_touched = Some(Instant::now());
        match guard.files.get(&normalized) {
            Some(TrackedEntry {
                generation,
                snapshot: TrackedSnapshot::Present(snapshot),
            }) => (*generation, snapshot.clone()),
            Some(TrackedEntry {
                snapshot: TrackedSnapshot::Missing,
                ..
            }) => return Err(ReadState::Stale),
            None => return Err(ReadState::Unread),
        }
    };

    let current = stable_read(path).await.map_err(|_| ReadState::Stale)?;
    if baseline.1 != current.snapshot {
        return Err(ReadState::Stale);
    }

    Ok((
        current.bytes,
        MutationSlot {
            session_id: session_id.to_string(),
            normalized_path: normalized,
            session_reads: entry,
            generation: Some(baseline.0),
        },
    ))
}

/// Capture the tracker slot before creating a path. The generation is a CAS
/// token even when the slot is absent, so a concurrent same-session Read cannot
/// be silently overwritten by the writer's post-write baseline update.
pub(crate) async fn capture_write_slot(session_id: &str, path: &str) -> MutationSlot {
    let normalized = normalize_path(path).await;
    let entry = tracker()
        .entry(session_id.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(SessionReads::default())))
        .clone();
    let generation = {
        let mut guard = entry.lock().await;
        guard.last_touched = Some(Instant::now());
        guard.files.get(&normalized).map(|value| value.generation)
    };

    cleanup_if_needed().await;
    MutationSlot {
        session_id: session_id.to_string(),
        normalized_path: normalized,
        session_reads: entry,
        generation,
    }
}

/// Check the committed bytes even when no session tracks the file. Advance a
/// session baseline only on an exact match. The pre-mutation generation is a CAS
/// token for both existing and newly-created files. If a concurrent Read has
/// already registered the exact verified version, the operation is idempotently
/// successful; any other generation change is a conflict and leaves that newer
/// baseline untouched.
pub(crate) async fn verify_committed_write(
    tool: &str,
    path: &str,
    slot: Option<&MutationSlot>,
    expected_bytes: &[u8],
) -> Result<BaselineAdvance, ToolError> {
    let conflict = || {
        ToolError::Execution(format!(
            "{tool} committed, but the target changed before it could be verified. Call Read again"
        ))
    };
    let normalized = normalize_path(path).await;
    if slot.is_some_and(|slot| slot.normalized_path != normalized) {
        return Err(conflict());
    }

    // Sessionless edits can exceed the tracker limit. Bound their verification
    // by the known output size without admitting larger session snapshots.
    let limit = if slot.is_some() {
        MAX_TRACKED_FILE_SIZE
    } else {
        MAX_TRACKED_FILE_SIZE.max((expected_bytes.len() as u64).saturating_add(1))
    };
    let current = stable_read_with_limit(path, limit)
        .await
        .map_err(|_| conflict())?;
    if current.bytes != expected_bytes {
        let offset = current
            .bytes
            .iter()
            .zip(expected_bytes)
            .position(|(actual, expected)| actual != expected)
            .unwrap_or_else(|| current.bytes.len().min(expected_bytes.len()));
        return Err(ToolError::Execution(format!(
            "{tool} committed, but read-back content differs at byte offset {offset}. Call Read again"
        )));
    }

    let Some(slot) = slot else {
        return Ok(BaselineAdvance::Untracked);
    };
    #[cfg(test)]
    pause_before_advance_if_requested(slot).await;

    let Some(active_entry) = tracker().get(&slot.session_id).map(|value| value.clone()) else {
        return Err(conflict());
    };
    if !Arc::ptr_eq(&active_entry, &slot.session_reads) {
        return Err(conflict());
    }

    let mut guard = slot.session_reads.lock().await;
    guard.last_touched = Some(Instant::now());
    let slot_is_unchanged = match (slot.generation, guard.files.get(&normalized)) {
        (None, None) => true,
        (Some(expected), Some(entry)) => entry.generation == expected,
        _ => false,
    };

    if slot_is_unchanged {
        guard.store(
            normalized,
            TrackedSnapshot::Present(current.snapshot.clone()),
        );
        return Ok(BaselineAdvance::Advanced);
    }

    if guard.files.get(&normalized).is_some_and(|entry| {
        matches!(
            &entry.snapshot,
            TrackedSnapshot::Present(snapshot) if snapshot == &current.snapshot
        )
    }) {
        Ok(BaselineAdvance::AlreadyCurrent)
    } else {
        Err(conflict())
    }
}

#[cfg(test)]
#[derive(Clone)]
struct TestAdvancePause {
    session_id: String,
    normalized_path: String,
    reached: Arc<Notify>,
    resume: Arc<Notify>,
}

#[cfg(test)]
fn test_advance_pauses() -> &'static std::sync::Mutex<Vec<TestAdvancePause>> {
    static PAUSES: OnceLock<std::sync::Mutex<Vec<TestAdvancePause>>> = OnceLock::new();
    PAUSES.get_or_init(|| std::sync::Mutex::new(Vec::new()))
}

#[cfg(test)]
pub(crate) async fn pause_next_advance_for_test(
    session_id: &str,
    path: &str,
) -> (Arc<Notify>, Arc<Notify>) {
    let pause = TestAdvancePause {
        session_id: session_id.to_string(),
        normalized_path: normalize_path(path).await,
        reached: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
    };
    let handles = (pause.reached.clone(), pause.resume.clone());
    test_advance_pauses().lock().unwrap().push(pause);
    handles
}

#[cfg(test)]
async fn pause_before_advance_if_requested(slot: &MutationSlot) {
    let pause = {
        let mut pauses = test_advance_pauses().lock().unwrap();
        pauses
            .iter()
            .position(|pause| {
                pause.session_id == slot.session_id && pause.normalized_path == slot.normalized_path
            })
            .map(|position| pauses.swap_remove(position))
    };

    if let Some(pause) = pause {
        pause.reached.notify_one();
        pause.resume.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session_id(label: &str) -> String {
        format!("read-tracker-{label}-{}", uuid::Uuid::new_v4())
    }

    #[test]
    fn bounded_comparison_checks_later_chunks_and_size() -> io::Result<()> {
        let file = tempfile::NamedTempFile::new()?;
        let mut expected = vec![b'a'; 128 * 1024 + 1];
        std::fs::write(file.path(), &expected)?;
        let path = file.path().to_str().unwrap();
        let size = expected.len() as u64;
        assert!(matches_bounded(path, &expected, size)?);
        expected[128 * 1024] = b'b';
        assert!(!matches_bounded(path, &expected, size)?);
        assert!(!matches_bounded(path, &expected[..128 * 1024], size)?);
        assert_eq!(
            matches_bounded(path, &expected, size - 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        Ok(())
    }

    #[tokio::test]
    async fn read_state_transitions_from_fresh_to_stale_after_external_change() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), "v1").await.unwrap();
        let path = file.path().to_string_lossy().to_string();
        let session = session_id("fresh-stale");

        mark_read(&session, &path).await.unwrap();
        assert!(has_read(&session, &path).await);
        assert_eq!(read_state(&session, &path).await, ReadState::Fresh);

        tokio::fs::write(file.path(), "v2 changed").await.unwrap();
        assert_eq!(read_state(&session, &path).await, ReadState::Stale);
    }

    #[tokio::test]
    async fn same_size_rewrite_is_stale_even_when_mtime_is_restored() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), "aaaa").await.unwrap();
        let original_modified = std::fs::metadata(file.path()).unwrap().modified().unwrap();
        let path = file.path().to_string_lossy().to_string();
        let session = session_id("same-size-digest");

        mark_read(&session, &path).await.unwrap();
        tokio::fs::write(file.path(), "bbbb").await.unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(file.path())
            .unwrap()
            .set_modified(original_modified)
            .unwrap();

        let rewritten = std::fs::metadata(file.path()).unwrap();
        assert_eq!(rewritten.len(), 4);
        assert_eq!(rewritten.modified().unwrap(), original_modified);
        assert_eq!(read_state(&session, &path).await, ReadState::Stale);
    }

    #[tokio::test]
    async fn verified_write_advances_the_exact_previous_baseline() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), "before").await.unwrap();
        let path = file.path().to_string_lossy().to_string();
        let session = session_id("advance");

        mark_read(&session, &path).await.unwrap();
        let (_, slot) = read_if_fresh(&session, &path).await.unwrap();
        tokio::fs::write(file.path(), "after").await.unwrap();

        assert_eq!(
            verify_committed_write("Write", &path, Some(&slot), b"after")
                .await
                .unwrap(),
            BaselineAdvance::Advanced
        );
        assert_eq!(read_state(&session, &path).await, ReadState::Fresh);
    }

    #[tokio::test]
    async fn post_write_verification_mismatch_does_not_advance_baseline() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), "before").await.unwrap();
        let path = file.path().to_string_lossy().to_string();
        let session = session_id("verify-mismatch");

        mark_read(&session, &path).await.unwrap();
        let (_, slot) = read_if_fresh(&session, &path).await.unwrap();
        tokio::fs::write(file.path(), "external").await.unwrap();

        let error = verify_committed_write("Write", &path, Some(&slot), b"intended")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("byte offset 0"));
        assert_eq!(read_state(&session, &path).await, ReadState::Stale);
    }

    #[tokio::test]
    async fn untracked_readback_reports_the_first_differing_byte_without_file_content() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_str().unwrap();
        for (expected, actual, offset) in [
            ("中private", "中changed", 3),
            ("private", "priv", 4),
            ("private", "private-extra", 7),
        ] {
            tokio::fs::write(path, actual).await.unwrap();
            let error = verify_committed_write("Edit", path, None, expected.as_bytes())
                .await
                .unwrap_err();
            let ToolError::Execution(message) = error else {
                panic!("expected execution failure")
            };
            assert_eq!(message, format!("Edit committed, but read-back content differs at byte offset {offset}. Call Read again"));
        }
    }

    #[tokio::test]
    async fn verifying_large_untracked_output_does_not_expand_the_read_limit() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_str().unwrap();
        let output = vec![b'x'; MAX_TRACKED_FILE_SIZE as usize + 1];
        tokio::fs::write(path, &output).await.unwrap();
        assert_eq!(
            verify_committed_write("Write", path, None, &output)
                .await
                .unwrap(),
            BaselineAdvance::Untracked
        );
        assert_eq!(
            stable_read(path).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[tokio::test]
    async fn concurrent_same_session_read_of_verified_version_is_idempotent() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), "before").await.unwrap();
        let path = file.path().to_string_lossy().to_string();
        let session = session_id("concurrent-read-cas");

        mark_read(&session, &path).await.unwrap();
        let (_, slot) = read_if_fresh(&session, &path).await.unwrap();

        tokio::fs::write(file.path(), "after").await.unwrap();
        let concurrent_read = stable_read(&path).await.unwrap();
        mark_stable_read(&session, &path, &concurrent_read).await;

        assert_eq!(
            verify_committed_write("Write", &path, Some(&slot), b"after")
                .await
                .unwrap(),
            BaselineAdvance::AlreadyCurrent
        );
        assert_eq!(read_state(&session, &path).await, ReadState::Fresh);
    }

    #[tokio::test]
    async fn concurrent_same_session_read_of_other_version_is_a_conflict() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), "before").await.unwrap();
        let path = file.path().to_string_lossy().to_string();
        let session = session_id("concurrent-other-cas");

        mark_read(&session, &path).await.unwrap();
        let (_, slot) = read_if_fresh(&session, &path).await.unwrap();

        tokio::fs::write(file.path(), "other").await.unwrap();
        let concurrent_read = stable_read(&path).await.unwrap();
        mark_stable_read(&session, &path, &concurrent_read).await;
        tokio::fs::write(file.path(), "intended").await.unwrap();

        let error = verify_committed_write("Write", &path, Some(&slot), b"intended")
            .await
            .unwrap_err();
        assert!(
            matches!(error, ToolError::Execution(message) if message.contains("target changed") && !message.contains("byte offset"))
        );
        assert_eq!(read_state(&session, &path).await, ReadState::Stale);
    }

    #[tokio::test]
    async fn missing_file_marked_read_is_treated_as_stale_for_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.txt");
        let path_str = path.to_string_lossy().to_string();
        let session = session_id("missing");

        mark_read(&session, &path_str).await.unwrap();
        assert!(has_read(&session, &path_str).await);
        assert_eq!(read_state(&session, &path_str).await, ReadState::Stale);
    }

    #[tokio::test]
    async fn failed_non_missing_mark_does_not_overwrite_the_prior_baseline() {
        let file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(file.path(), "v1").await.unwrap();
        let path = file.path().to_string_lossy().to_string();
        let session = session_id("failed-mark");

        mark_read(&session, &path).await.unwrap();
        let normalized = normalize_path(&path).await;
        let entry = tracker().get(&session).unwrap().clone();
        let before_generation = entry.lock().await.files[&normalized].generation;

        std::fs::OpenOptions::new()
            .write(true)
            .open(file.path())
            .unwrap()
            .set_len(MAX_TRACKED_FILE_SIZE + 1)
            .unwrap();
        let error = mark_read(&session, &path).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        let after_generation = entry.lock().await.files[&normalized].generation;
        assert_eq!(after_generation, before_generation);
        assert_eq!(read_state(&session, &path).await, ReadState::Stale);
    }

    #[tokio::test]
    async fn normalize_path_canonicalizes_real_and_missing_paths() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("real.txt");
        tokio::fs::write(&file_path, "hello").await.unwrap();

        // A real path is canonicalized to the resolved absolute form.
        let raw = file_path.to_string_lossy().to_string();
        let normalized = normalize_path(&raw).await;
        let canonical = tokio::fs::canonicalize(&file_path).await.unwrap();
        assert_eq!(normalized, canonical.to_string_lossy().to_string());

        // A missing target uses its canonical parent plus unresolved suffix.
        let missing = dir.path().join("does_not_exist.txt");
        let missing_str = missing.to_string_lossy().to_string();
        assert_eq!(
            normalize_path(&missing_str).await,
            canonical
                .parent()
                .unwrap()
                .join("does_not_exist.txt")
                .to_string_lossy()
                .into_owned()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn missing_path_key_is_stable_across_creation_through_tmp_alias() {
        let dir = tempfile::Builder::new()
            .prefix("bamboo-read-tracker-")
            .tempdir_in("/tmp")
            .unwrap();
        let path = dir.path().join("created.txt");
        let path_str = path.to_string_lossy().to_string();

        let before = normalize_path(&path_str).await;
        tokio::fs::write(&path, "created").await.unwrap();
        let after = normalize_path(&path_str).await;

        assert_eq!(before, after);
    }
}
