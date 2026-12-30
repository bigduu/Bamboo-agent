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
// A personal Supervisor also keeps management records and long-lived task
// state. Limit its projection to one quarter of the existing shared budget.
const MAX_SUPERVISOR_CHECK_BYTES: usize = CACHE_BYTES / 4;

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
    logs: Vec<LogWatch>,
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

// Pin and observe every log used to validate this projection. The commit
// file may be unchanged during a failed append or an external edit.
pub(super) struct LogWatch {
    path: PathBuf,
    version: FileVersion,
    watch: Freshness,
    #[cfg(not(windows))]
    _file: File,
}

impl LogWatch {
    pub(super) fn start(path: &Path, file: &File) -> Option<Self> {
        Self::for_reader(path, file, Reader::Control)
    }
    fn for_reader(path: &Path, file: &File, reader: Reader) -> Option<Self> {
        #[cfg(not(windows))]
        let retained = file.try_clone().ok()?;
        #[cfg(not(windows))]
        let file = &retained;
        let version = opened_file_version(file)?;
        if reader == Reader::Control && !version.can_cache_main() {
            return None;
        }
        Some(Self {
            path: path.to_owned(),
            version,
            watch: Freshness::start(file, reader)?,
            #[cfg(not(windows))]
            _file: retained,
        })
    }

    pub(super) fn current(&self) -> bool {
        #[cfg(not(target_os = "macos"))]
        if matches!(self.watch, Freshness::SettledControl) {
            return super::history_log::log_version(&self.path) == Some(self.version);
        }
        current_token_version(&self.path) == Some(self.version) && self.watch.unchanged()
    }
}

impl Entry {
    fn unchanged(&self) -> bool {
        self.watch.unchanged() && self.logs.iter().all(LogWatch::current)
    }
}

#[derive(Clone)]
struct EntryWeight;

impl Weighter<Key, Arc<Entry>> for EntryWeight {
    fn weight(&self, _key: &Key, entry: &Arc<Entry>) -> u64 {
        // Limit retained descriptors and unlinked Main bytes as well as heap.
        (entry.bytes.capacity() as u64)
            .max(
                entry
                    .logs
                    .iter()
                    .fold(entry.version.len, |n, log| {
                        n.saturating_add(log.version.len)
                    })
                    .div_ceil(64),
            )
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

fn validated(path: &Path, file: &mut File, reader: Reader) -> io::Result<Vec<u8>> {
    validated_observed(path, file, reader, |_, _| {})
}

fn validated_observed(
    path: &Path,
    file: &mut File,
    reader: Reader,
    mut observe: impl FnMut(&Path, &File),
) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let stored_bytes = bytes.len();
    let bytes = super::history_log::hydrate_observed(
        path,
        cold_main::decode(bytes)?,
        usize::MAX,
        |_, path, log, _| observe(path, log),
    )?;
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
    // Keep legacy files and pending responses on full reads.
    if compact_main::section_length(full).is_err() {
        return Ok(None);
    }
    let session: bamboo_domain::Session = serde_json::from_slice(full)?;
    Ok(typed_projection(&session, ProofView::CheckOnly))
}

fn typed_projection(session: &bamboo_domain::Session, view: ProofView) -> Option<Vec<u8>> {
    if session.pending_question.is_some() {
        return None;
    }
    let limit = if session.authority_identity.is_ordinary() {
        MAX_CONTROL_BYTES
    } else {
        // Only a Child checking its ancestry can use a reduced Supervisor.
        // The full Main has already passed framing and typed decoding. Keep
        // incarnation, management, generation and all other control fields
        // for validate_pair to compare against the live sidecar at each sink.
        if !matches!(view, ProofView::CheckOnly) || session.supervisor_incarnation_id().is_none() {
            return None;
        }
        super::supervisor::validate_identity(session).ok()?;
        MAX_SUPERVISOR_CHECK_BYTES
    };
    let mut control = super::recent_history::BoundedBytes::new(limit);
    if serde_json::to_writer(&mut control, &session.clone_without_transcript()).is_err() {
        return None;
    }
    Some(control.into_boxed_slice().into_vec())
}

// Dirty shared mappings can change without a new timestamp or vnode event.
// Keep proof data for at most the active execution and verify every byte
// of a fresh read. Never wait for cache capacity while
// holding physical locks. The budget spans all simultaneous writers.
static PROOF_BYTES: Semaphore = Semaphore::const_new(64 * 1024 * 1024);

pub(super) struct CheckedMain {
    path: PathBuf,
    manifest_len: usize,
    logs: Vec<super::history_log::CheckedLog>,
    bytes: Vec<u8>,
    fields: Vec<u8>,
    supervisor_ancestor: bool,
    framed: bool,
    snapshot: Snapshot,
    _budget: SemaphorePermit<'static>,
}

enum Snapshot {
    // The physical Main already is the validated JSON.
    Inline,
    // Framed and plain JSONL share one copy of the hydrated transcript.
    Hydrated(Vec<u8>),
    // Keep only the validated control projection and stream digests.
    FieldsOnly,
}

/// A writer is bound to one Main. Readers pin an immutable generation
/// without holding a map lock through I/O or deserialization. A generation
/// is evidence about bytes, never a permission grant.
#[derive(Clone, Default)]
pub(super) struct ProofCache(Arc<arc_swap::ArcSwapOption<CheckedMain>>);

#[derive(Clone, Copy)]
pub(super) enum ProofView {
    Snapshot,
    Fields,
    /// A Child writer never reconciles a transcript from its fence check.
    /// Retain the exact physical evidence, without a duplicate hydrated copy.
    CheckOnly,
}

impl CheckedMain {
    pub(super) fn matches_rows(&self, stream: usize, physical: &[u8]) -> bool {
        self.logs
            .get(stream)
            .zip(self.snapshot())
            .is_some_and(|(log, bytes)| log.matches_rows(bytes, physical))
    }

    fn snapshot(&self) -> Option<&[u8]> {
        match &self.snapshot {
            Snapshot::Inline => Some(&self.bytes),
            Snapshot::Hydrated(bytes) => Some(bytes),
            Snapshot::FieldsOnly => None,
        }
    }

    fn matches(&self, raw: &[u8]) -> bool {
        self.bytes == raw
            && self
                .logs
                .iter()
                .all(|log| log.current(self.snapshot()).unwrap_or(false))
    }
}

impl ProofCache {
    /// Reuse only an already checked framed Main, never fill a writer proof
    /// from an unlocked control read. Contention and misses use the bounded
    /// sidecar decoder. The marker and live tool proof are checked separately.
    pub(super) fn linked_fields(
        &self,
        path: &Path,
        raw: &[u8],
        limit: usize,
    ) -> Option<bamboo_domain::Session> {
        if std::env::var_os("BAMBOO_DISABLE_ACTOR_PROOF_CACHE").is_some() {
            return None;
        }
        let entry = self.0.load_full().filter(|e| e.path == path)?;
        // Preserve the bounded runtime read even if the execution also
        // retained a much larger transcript for its next full checkpoint.
        if !entry.framed
            || entry.snapshot().is_none()
            || entry.manifest_len > limit
            || entry
                .logs
                .iter()
                .map(|log| log.committed_len())
                .sum::<usize>()
                > limit
            || !entry.matches(raw)
        {
            return None;
        }
        serde_json::from_slice(&entry.fields).ok()
    }

    /// Always materialize the whole transcript for reconciliation. Populate
    /// this writer's proof at the same time so a later unchanged fence only
    /// needs to compare the exact physical generation and stream prefixes.
    #[cfg(test)]
    pub(super) fn snapshot(&self, path: &Path) -> io::Result<bamboo_domain::Session> {
        self.load(path, ProofView::Snapshot)
    }

    /// Only for checks that discard the transcript. A snapshot or message
    /// consumer must use snapshot even when this proof has a cache hit.
    pub(super) fn fields(&self, path: &Path) -> io::Result<bamboo_domain::Session> {
        self.load(path, ProofView::Fields)
    }

    pub(super) fn load(&self, path: &Path, view: ProofView) -> io::Result<bamboo_domain::Session> {
        if !std::fs::symlink_metadata(path)?.is_file() {
            return Err(io::Error::other("expected regular Main"));
        }
        let raw = std::fs::read(path)?;
        if std::env::var_os("BAMBOO_DISABLE_ACTOR_PROOF_CACHE").is_some() {
            return Self::uncached(path, raw);
        }
        self.read(path, raw, &PROOF_BYTES, view)
    }

    fn uncached(path: &Path, raw: Vec<u8>) -> io::Result<bamboo_domain::Session> {
        full_session(&super::history_log::hydrate(
            path,
            cold_main::decode(raw)?,
            usize::MAX,
        )?)
    }

    fn read(
        &self,
        path: &Path,
        raw: Vec<u8>,
        budget: &'static Semaphore,
        view: ProofView,
    ) -> io::Result<bamboo_domain::Session> {
        // Only compare stream prefixes if this generation holds the requested
        // view. Otherwise the cold decoder verifies them in its single pass.
        let prior = self.0.load_full().filter(|e| e.path == path);
        if let Some(entry) = prior.as_ref() {
            let bytes = match view {
                ProofView::Fields if entry.supervisor_ancestor => None,
                ProofView::Fields | ProofView::CheckOnly => Some(entry.fields.as_slice()),
                ProofView::Snapshot => entry.snapshot(),
            };
            if let Some(bytes) = bytes.filter(|_| entry.matches(&raw)) {
                tracing::debug!(target:"bamboo.session_persistence", phase="main_generation_reused",
                    snapshot=matches!(view, ProofView::Snapshot),
                    fields_only=matches!(entry.snapshot, Snapshot::FieldsOnly),
                    "Verified Main and every committed history prefix");
                return super::actor_transcript::decode(bytes).map_err(io::Error::other);
            }
            self.0.compare_and_swap(&prior, None);
        }
        let archived = cold_main::is_archived(&raw);
        let framed = !archived && raw.contains(&0);
        let manifest = if archived {
            Some(cold_main::decode(raw.clone())?)
        } else if framed {
            Some(super::checkpoint_log::decode_log(
                &raw,
                cold_main::MAX_ARCHIVE_MAIN_BYTES,
            )?)
        } else {
            None
        };
        let mut logs = Vec::new();
        let bytes = manifest.as_deref().unwrap_or(&raw);
        let manifest_len = bytes.len();
        let hydrated = if memchr::memmem::find(bytes, b"_bamboo_jsonl_v1").is_some() {
            Some(super::history_log::checked(
                path,
                manifest.unwrap_or_else(|| raw.clone()),
                &mut logs,
            )?)
        } else {
            manifest
        };
        // Keep the old generation available to compare unchanged physical
        // rows during hydration, then release its permit before reserving.
        drop(prior);
        let full = hydrated.as_deref().unwrap_or(&raw);
        let session = full_session(full)?;
        if (!framed && full.len() < 64 * 1024) || compact_main::section_length(full).is_err() {
            return Ok(session);
        }
        let Some(fields) = typed_projection(&session, view) else {
            return Ok(session);
        };
        let base = std::mem::size_of::<CheckedMain>()
            .saturating_add(path.as_os_str().len())
            .saturating_add(raw.capacity())
            .saturating_add(fields.capacity())
            .saturating_add(logs.capacity() * std::mem::size_of::<super::history_log::CheckedLog>())
            .saturating_add(logs.iter().map(|log| log.weight()).sum::<usize>());
        let reserve = |size: usize| budget.try_acquire_many(u32::try_from(size).ok()?).ok();
        let layout = logs
            .iter()
            .map(|log| log.layout_weight())
            .sum::<Option<usize>>();
        let full = layout
            .filter(|_| !matches!(view, ProofView::CheckOnly))
            .and_then(|rows| {
                reserve(
                    base.saturating_add(rows)
                        .saturating_add(hydrated.as_ref().map_or(0, Vec::capacity)),
                )
            });
        let (snapshot, permit) = if let Some(permit) = full {
            (
                hydrated.map_or(Snapshot::Inline, Snapshot::Hydrated),
                permit,
            )
        } else if let Some(permit) = reserve(base) {
            for log in &mut logs {
                log.discard_layout();
            }
            (Snapshot::FieldsOnly, permit)
        } else {
            return Ok(session);
        };
        let proof = Arc::new(CheckedMain {
            path: path.to_owned(),
            manifest_len,
            logs,
            bytes: raw,
            fields,
            supervisor_ancestor: !session.authority_identity.is_ordinary(),
            framed,
            snapshot,
            _budget: permit,
        });
        for (stream, log) in proof.logs.iter().enumerate() {
            log.share_rows(&proof, stream);
        }
        self.0.store(Some(proof));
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
        return validated(path.as_path(), &mut file, reader).map(Arc::new);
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
        GuardResult::Value(old) if old.version != version || !old.unchanged() => {
            // Another reader may already have replaced the observed entry.
            cache.remove_if(&key, |entry| Arc::ptr_eq(entry, &old));
            lookup()
        }
        other => other,
    };
    match result {
        GuardResult::Value(entry)
            if entry.version == version && current(&file) && entry.unchanged() =>
        {
            tracing::trace!(target: "bamboo.control_io", phase = "hit", main_bytes = version.len,
                control_bytes = entry.bytes.len(), "reused validated Main control fields");
            Ok(Arc::clone(&entry.bytes))
        }
        GuardResult::Guard(guard) => {
            let Some(watch) = start_watch(&file, reader) else {
                return validated(&key.0, &mut file, reader).map(Arc::new);
            };
            let mut logs = Some(Vec::new());
            let full = validated_observed(&key.0, &mut file, reader, |path, file| {
                if let Some(active) = logs.as_mut() {
                    match LogWatch::for_reader(path, file, reader) {
                        Some(watch) => active.push(watch),
                        None => logs = None,
                    }
                }
            })?;
            let Some(logs) = logs else {
                return Ok(Arc::new(full));
            };
            let control = project_for(&full, reader)?;
            if !current(&file) || !watch.unchanged() || !logs.iter().all(LogWatch::current) {
                return validated(&key.0, &mut open(&key.0, reader)?, reader).map(Arc::new);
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
                    logs,
                    bytes: bytes.clone(),
                }));
                return Ok(bytes);
            }
            Ok(Arc::new(full))
        }
        _ => validated(&key.0, &mut open(&key.0, reader)?, reader).map(Arc::new),
    }
}

/// Admission needs the entire validated generation for both identity and
/// execution. A cached projection can never supply its transcript.
pub(super) async fn read_full(path: &Path) -> io::Result<Vec<u8>> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut file = open(&path, Reader::Control)?;
        validated(&path, &mut file, Reader::Control)
    })
    .await?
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
