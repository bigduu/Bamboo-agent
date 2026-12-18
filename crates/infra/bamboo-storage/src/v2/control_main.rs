//! A validated Main generation for readers that ignore the two transcript fields.
//! Runtime sidecars, revocations, overlays and authority proofs are checked by
//! each caller, including after it acquires the final set of locks.

use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use quick_cache::sync::{Cache, GuardResult};
use quick_cache::Weighter;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::sync::{Semaphore, SemaphorePermit};

use super::recent_history::{opened_file_version, FileVersion};
use super::{cold_main, compact_main};

const CACHE_BYTES: usize = 4 * 1024 * 1024;
const MAX_CONTROL_BYTES: usize = 256 * 1024;

// A control reader can ignore malformed message payloads. Never grant a
// token proof from such a projection, even for exactly the same inode.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Reader {
    Control,
    ChildToken,
}
// A long stream can rewrite a large Main many times. Pin at most one
// generation per path and reader so old inodes cannot crowd out new ones.
type Key = (PathBuf, Reader);

struct Entry {
    // Pin Unix inodes against reuse. A retained Windows file handle can
    // prevent deletion or replacement, so only the directory watch survives.
    #[cfg(not(windows))]
    _generation: File,
    version: FileVersion,
    watch: Freshness,
    bytes: Arc<Vec<u8>>,
}

#[cfg(target_os = "macos")]
mod change_watch;
#[cfg(target_os = "macos")]
pub(super) use change_watch::ChangeWatch;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux::ChangeWatch;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
use windows::ChangeWatch;

enum Freshness {
    #[cfg(not(target_os = "macos"))]
    SettledControl,
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    Watched(ChangeWatch),
}

impl Freshness {
    fn start(_file: &File, _reader: Reader) -> Option<Self> {
        #[cfg(not(target_os = "macos"))]
        if _reader == Reader::Control {
            // Only ordinary control reads can rely on can_cache_main alone.
            return Some(Self::SettledControl);
        }
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        {
            ChangeWatch::start(_file).map(Self::Watched)
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
        None
    }

    fn unchanged(&self) -> bool {
        match self {
            #[cfg(not(target_os = "macos"))]
            Self::SettledControl => true,
            #[cfg(any(target_os = "macos", target_os = "linux", windows))]
            Self::Watched(watch) => watch.unchanged(),
        }
    }
}

#[derive(Clone)]
struct EntryWeight;

impl Weighter<Key, Arc<Entry>> for EntryWeight {
    fn weight(&self, _key: &Key, entry: &Arc<Entry>) -> u64 {
        // Limit retained descriptors and unlinked Main bytes as well as heap.
        (entry.bytes.capacity() as u64)
            .max(entry.version.len.div_ceil(64))
            .max((CACHE_BYTES / 64) as u64)
    }
}

type MainCache = Cache<Key, Arc<Entry>, EntryWeight>;

fn new_cache() -> MainCache {
    Cache::with_weighter(64, CACHE_BYTES as u64, EntryWeight)
}

static CACHE: LazyLock<Arc<MainCache>> = LazyLock::new(|| Arc::new(new_cache()));

#[derive(Deserialize)]
struct Payloads<'a> {
    #[serde(borrow)]
    messages: Option<&'a RawValue>,
    #[serde(borrow)]
    provider_transcript: Option<&'a RawValue>,
    #[serde(borrow)]
    pending_question: Option<&'a RawValue>,
}

fn projection(bytes: &[u8]) -> Option<Vec<u8>> {
    // Only project validated UTF-8. Preserve original syntax and duplicate,
    // missing or aliased control fields for the caller's own typed decoder.
    let raw = std::str::from_utf8(bytes).ok()?;
    let fields: Payloads<'_> = serde_json::from_str(raw).ok()?;
    if fields.pending_question.is_some() {
        // A sidecar ahead of Main may need the original pending tool result.
        return None;
    }
    let mut ranges = Vec::with_capacity(2);
    for value in [fields.messages, fields.provider_transcript]
        .into_iter()
        .flatten()
    {
        let value = value.get();
        let start = value.as_ptr() as usize - raw.as_ptr() as usize;
        ranges.push(start..start + value.len());
    }
    let len =
        bytes.len() - ranges.iter().map(|range| range.len()).sum::<usize>() + 2 * ranges.len();
    if len > MAX_CONTROL_BYTES {
        return None;
    }
    ranges.sort_unstable_by_key(|range| range.start);
    let mut control = Vec::with_capacity(len);
    let mut cursor = 0;
    for range in ranges {
        control.extend_from_slice(&bytes[cursor..range.start]);
        control.extend_from_slice(b"[]");
        cursor = range.end;
    }
    control.extend_from_slice(&bytes[cursor..]);
    Some(control)
}

fn open(path: &Path, reader: Reader) -> io::Result<File> {
    let mut options = File::options();
    options.read(true);
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    if reader == Reader::ChildToken {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    if reader == Reader::ChildToken {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    #[cfg(windows)]
    if reader == Reader::ChildToken {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other(
                "unexpected reparse point in Child proof Main",
            ));
        }
    }
    if reader == Reader::ChildToken && !file.metadata()?.is_file() {
        return Err(io::Error::other("expected regular Child proof Main"));
    }
    Ok(file)
}

// NTFS may defer updates to timestamps and notifications while a writer
// has the file open. Check for writers only during the final identity probe.
// A sharing conflict falls back to the original fully shared typed read.
fn current_token_version(path: &Path) -> Option<FileVersion> {
    #[cfg(windows)]
    let file = {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE, FILE_SHARE_READ,
        };
        File::options()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .ok()?
    };
    #[cfg(not(windows))]
    let file = open(path, Reader::ChildToken).ok()?;
    #[cfg(target_os = "linux")]
    if !linux::no_writers(&file) {
        return None;
    }
    opened_file_version(&file)
}

fn validated(file: &mut File, reader: Reader) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let stored_bytes = bytes.len();
    let bytes = cold_main::decode(bytes)?;
    if reader == Reader::ChildToken {
        tracing::trace!(target: "bamboo.child_proof", main_bytes = bytes.len() as u64);
    }
    compact_main::validate_full_main(&bytes)?;
    tracing::trace!(target: "bamboo.control_io", phase = "full_read", stored_bytes,
        logical_bytes = bytes.len(), "validated canonical Main for a control read");
    Ok(bytes)
}

fn project_for(full: &[u8], reader: Reader) -> io::Result<Option<Vec<u8>>> {
    if reader == Reader::Control {
        return Ok(projection(full));
    }
    // Check the original typed payload before dropping any transcript fields.
    // Keep legacy files, special authorities and pending responses on full reads.
    if compact_main::section_length(full).is_err() {
        return Ok(None);
    }
    let session: bamboo_domain::Session = serde_json::from_slice(full)?;
    Ok(typed_projection(&session))
}

fn typed_projection(session: &bamboo_domain::Session) -> Option<Vec<u8>> {
    if !session.authority_identity.is_ordinary() || session.pending_question.is_some() {
        return None;
    }
    let mut control = super::recent_history::BoundedBytes::new(MAX_CONTROL_BYTES);
    if serde_json::to_writer(&mut control, &session.clone_without_transcript()).is_err() {
        return None;
    }
    Some(control.into_boxed_slice().into_vec())
}

// Dirty shared mappings can change without a new timestamp or vnode event.
// Keep the validated bytes only for the lifetime of this writer proof and
// compare every byte of a fresh read. Never wait for cache capacity while
// holding physical locks. The budget spans all simultaneous writers.
static PROOF_BYTES: Semaphore = Semaphore::const_new(64 * 1024 * 1024);

struct CheckedMain {
    bytes: Vec<u8>,
    fields: Vec<u8>,
    _budget: SemaphorePermit<'static>,
}

#[derive(Clone, Default)]
pub(super) struct ProofCache(
    Arc<std::sync::Mutex<std::collections::HashMap<PathBuf, CheckedMain>>>,
);

impl ProofCache {
    /// Only for checks that discard the transcript. A snapshot or message
    /// consumer must use full_session even when this proof has a cache hit.
    pub(super) fn fields(&self, path: &Path, bytes: Vec<u8>) -> io::Result<bamboo_domain::Session> {
        if bytes.len() < 64 * 1024 || std::env::var_os("BAMBOO_DISABLE_ACTOR_PROOF_CACHE").is_some()
        {
            return full_session(&bytes);
        }
        self.read(path, bytes, &PROOF_BYTES)
    }

    fn read(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        budget: &'static Semaphore,
    ) -> io::Result<bamboo_domain::Session> {
        let Ok(mut entries) = self.0.try_lock() else {
            return full_session(&bytes);
        };
        if let Some(entry) = entries.get(path) {
            if entry.bytes == bytes {
                return Ok(serde_json::from_slice(&entry.fields)?);
            }
            entries.remove(path);
        }
        let session = full_session(&bytes)?;
        if compact_main::section_length(&bytes).is_err() {
            return Ok(session);
        }
        let Some(fields) = typed_projection(&session) else {
            return Ok(session);
        };
        let weight = bytes.capacity().saturating_add(fields.capacity());
        if let Ok(permit) = budget.try_acquire_many(u32::try_from(weight).unwrap_or(u32::MAX)) {
            entries.insert(
                path.to_owned(),
                CheckedMain {
                    bytes,
                    fields,
                    _budget: permit,
                },
            );
        }
        Ok(session)
    }
}

pub(super) fn full_session(bytes: &[u8]) -> io::Result<bamboo_domain::Session> {
    compact_main::validate_full_main(bytes)?;
    super::actor_transcript::decode(bytes).map_err(io::Error::other)
}

fn read_blocking(cache: &MainCache, path: PathBuf, reader: Reader) -> io::Result<Arc<Vec<u8>>> {
    read_with_watch(cache, path, reader, Freshness::start)
}

fn read_with_watch(
    cache: &MainCache,
    path: PathBuf,
    reader: Reader,
    start_watch: impl FnOnce(&File, Reader) -> Option<Freshness>,
) -> io::Result<Arc<Vec<u8>>> {
    let mut file = open(&path, reader)?;
    let version = opened_file_version(&file).filter(|v| {
        v.len <= cold_main::MAX_ARCHIVE_MAIN_BYTES as u64
            && (reader == Reader::ChildToken || v.can_cache_main())
    });
    let Some(version) = version else {
        return validated(&mut file, reader).map(Arc::new);
    };
    let key = (path, reader);
    // A proof runs under physical writer guards. Never queue behind a cache fill.
    let timeout = (reader == Reader::ChildToken).then_some(std::time::Duration::ZERO);
    let current = |file: &File| {
        if reader == Reader::ChildToken {
            return current_token_version(&key.0) == Some(version);
        }
        opened_file_version(file) == Some(version)
    };
    let lookup = || cache.get_value_or_guard(&key, timeout);
    let result = match lookup() {
        GuardResult::Value(old) if old.version != version || !old.watch.unchanged() => {
            // Another reader may already have replaced the observed entry.
            cache.remove_if(&key, |entry| Arc::ptr_eq(entry, &old));
            lookup()
        }
        other => other,
    };
    match result {
        GuardResult::Value(entry)
            if entry.version == version && current(&file) && entry.watch.unchanged() =>
        {
            tracing::trace!(target: "bamboo.control_io", phase = "hit", main_bytes = version.len,
                control_bytes = entry.bytes.len(), "reused validated Main control fields");
            Ok(Arc::clone(&entry.bytes))
        }
        GuardResult::Guard(guard) => {
            let Some(watch) = start_watch(&file, reader) else {
                return validated(&mut file, reader).map(Arc::new);
            };
            let full = validated(&mut file, reader)?;
            let control = project_for(&full, reader)?;
            if !current(&file) || !watch.unchanged() {
                return validated(&mut open(&key.0, reader)?, reader).map(Arc::new);
            }
            if let Some(control) = control {
                tracing::debug!(target: "bamboo.control_io", phase = "fill", main_bytes = version.len,
                    control_bytes = control.len(), "projected validated Main control fields");
                let bytes = Arc::new(control);
                let _ = guard.insert(Arc::new(Entry {
                    #[cfg(not(windows))]
                    _generation: file,
                    version,
                    watch,
                    bytes: bytes.clone(),
                }));
                return Ok(bytes);
            }
            Ok(Arc::new(full))
        }
        _ => validated(&mut open(&key.0, reader)?, reader).map(Arc::new),
    }
}

pub(super) async fn read(path: &Path) -> io::Result<Arc<Vec<u8>>> {
    read_control(&CACHE, path).await
}

async fn read_control(cache: &Arc<MainCache>, path: &Path) -> io::Result<Arc<Vec<u8>>> {
    let path = path.to_owned();
    let cache = Arc::clone(cache);
    tokio::task::spawn_blocking(move || read_blocking(&cache, path, Reader::Control)).await?
}

/// Called only by the blocking Child token publisher. No permission or lease
/// decision is cached. The result must never be used as a durable Session.
pub(super) fn token_main(path: &Path) -> io::Result<bamboo_domain::Session> {
    read_token(&CACHE, path)
}

fn read_token(cache: &MainCache, path: &Path) -> io::Result<bamboo_domain::Session> {
    let bytes = read_blocking(cache, path.to_owned(), Reader::ChildToken)?;
    Ok(serde_json::from_slice(&bytes)?)
}

#[cfg(test)]
mod tests;
