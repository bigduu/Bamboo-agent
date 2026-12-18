//! Indexed reads of earlier visible history from an immutable V2 Main generation.
//! Indexes and page bytes are disposable. Only the normal V2 read under the task
//! gate decides whether the snapshot may be returned to the caller.
use std::fs::File;
use std::io::{self, Read};
use std::mem::{size_of, size_of_val};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use bamboo_domain::session::history::{
    is_hidden_from_ui, opens_history_tool_group, SessionHistoryBefore,
};
use bamboo_domain::{Message, Role, Session};
use quick_cache::{sync::Cache, Weighter};
use serde::de::{Error as _, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer as _};
use serde_json::value::RawValue;
use uuid::Uuid;

use super::recent_history::{file_version, opened_file_version, BoundedBytes, FileVersion};
use super::{
    cold_main, compact_main, control_main::LogWatch, history_log, validate_session_id,
    SessionStoreV2,
};

const INDEX_BUDGET: usize = 8 * 1024 * 1024;
const PINNED_MAIN_BUDGET: u64 = 256 * 1024 * 1024;
const MAX_INDEX_BYTES: usize = 1024 * 1024;
const PAGE_BUDGET: usize = 4 * 1024 * 1024;
const MAX_CACHED_PAGE: usize = 256 * 1024;

#[derive(Clone, Copy)]
struct Record {
    offset: u32,
    len: u32,
    group_start: u32,
}

impl Record {
    fn end(self) -> usize {
        self.offset as usize + self.len as usize
    }
}

struct HistoryIndex {
    // An unlinked inode cannot be recycled while an index for it is cached.
    _generation: File,
    messages: Option<File>,
    logs: Vec<LogWatch>,
    pinned: u64,
    #[cfg(target_os = "macos")]
    watch: super::control_main::ChangeWatch,
    cache_id: Uuid,
    control: Box<[u8]>,
    visible: Box<[Record]>,
}

#[derive(Clone)]
struct IndexWeight;
impl Weighter<(PathBuf, FileVersion), Option<Arc<HistoryIndex>>> for IndexWeight {
    fn weight(&self, key: &(PathBuf, FileVersion), value: &Option<Arc<HistoryIndex>>) -> u64 {
        let bytes = value.as_ref().map_or(0, |entry| {
            let heap = (entry.control.len() + size_of_val(entry.visible.as_ref())) as u64;
            // A replaced Main still occupies disk while its descriptor is retained.
            heap.max(
                key.1
                    .len
                    .saturating_add(entry.pinned)
                    .div_ceil(PINNED_MAIN_BUDGET / INDEX_BUDGET as u64),
            )
        });
        // Also bound the number of retained file descriptors and negative entries.
        bytes.max((INDEX_BUDGET / 64) as u64)
    }
}
#[derive(Clone)]
struct BytesWeight;
type PageKey = (Uuid, usize, usize);
impl Weighter<PageKey, Arc<[u8]>> for BytesWeight {
    fn weight(&self, _: &PageKey, bytes: &Arc<[u8]>) -> u64 {
        bytes.len().max(4096) as u64
    }
}
type IndexCache = Cache<(PathBuf, FileVersion), Option<Arc<HistoryIndex>>, IndexWeight>;
static INDEX: LazyLock<IndexCache> =
    LazyLock::new(|| Cache::with_weighter(64, INDEX_BUDGET as u64, IndexWeight));
static PAGES: LazyLock<Cache<PageKey, Arc<[u8]>, BytesWeight>> =
    LazyLock::new(|| Cache::with_weighter(64, PAGE_BUDGET as u64, BytesWeight));

#[derive(Deserialize)]
struct RawMessages<'a> {
    #[serde(borrow)]
    messages: &'a RawValue,
}

/// Validate each Message with the normal typed decoder, keeping only the visible
/// byte ranges. At most one decoded message is live, including on cold opens.
struct VisibleRecords {
    source_start: usize,
    capacity: usize,
}

impl<'de> Visitor<'de> for VisibleRecords {
    type Value = Option<Vec<Record>>;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a session message array")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut rows: A) -> Result<Self::Value, A::Error> {
        let mut visible = Vec::new();
        let mut tool_group = None;
        while let Some(raw) = rows.next_element::<&'de RawValue>()? {
            let message: Message = serde_json::from_str(raw.get()).map_err(A::Error::custom)?;
            if is_hidden_from_ui(&message) {
                continue;
            }
            if visible.len() == self.capacity {
                while rows.next_element::<IgnoredAny>()?.is_some() {}
                return Ok(None);
            }
            let ordinal = visible.len() as u32;
            if matches!(message.role, Role::User | Role::Assistant) {
                tool_group = opens_history_tool_group(&message).then_some(ordinal);
            }
            // RawValue borrows the original UTF-8 allocation, including JSON escapes.
            let record = raw.get();
            visible.push(Record {
                offset: (record.as_ptr() as usize - self.source_start) as u32,
                len: record.len() as u32,
                group_start: tool_group.unwrap_or(ordinal),
            });
        }
        Ok(Some(visible))
    }
}

impl HistoryIndex {
    fn is_current(&self, observed: Option<FileVersion>, expected: FileVersion) -> bool {
        let same_version = observed == Some(expected) && self.logs.iter().all(LogWatch::current);
        #[cfg(target_os = "macos")]
        {
            same_version && self.watch.unchanged()
        }
        #[cfg(not(target_os = "macos"))]
        {
            same_version
        }
    }

    fn build(path: &Path, file: &mut File, version: FileVersion) -> io::Result<Option<Arc<Self>>> {
        if version.len > cold_main::MAX_ARCHIVE_MAIN_BYTES as u64 {
            return Ok(None);
        }
        let generation = file.try_clone()?;
        #[cfg(target_os = "macos")]
        let watch = super::control_main::ChangeWatch::start(&generation)
            .ok_or(io::ErrorKind::Interrupted)?;
        let mut bytes = Vec::with_capacity(version.len as usize);
        file.take(version.len + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != version.len || opened_file_version(file) != Some(version) {
            return Err(io::Error::from(io::ErrorKind::Interrupted));
        }
        if cold_main::is_archived(&bytes) {
            return Ok(None); // The archive has a single compressed body.
        }
        let mut logs = Vec::new();
        let mut pinned = 0;
        let mut messages = None;
        let mut usable = true;
        let bytes = history_log::hydrate_observed(
            path,
            bytes,
            cold_main::MAX_ARCHIVE_MAIN_BYTES,
            |kind, path, file, len| {
                let Some(watch) = LogWatch::start(path, file) else {
                    usable = false;
                    return;
                };
                logs.push(watch);
                pinned += len;
                if kind == history_log::Stream::Messages {
                    messages = file.try_clone().ok().map(|f| (f, len));
                    usable &= messages.is_some();
                }
            },
        )?;
        if !usable {
            return Ok(None);
        }
        let raw = std::str::from_utf8(&bytes).map_err(io::Error::other)?;
        compact_main::validate_full_main(&bytes)?;
        let array = serde_json::from_str::<RawMessages>(raw)
            .map_err(io::Error::other)?
            .messages
            .get();
        let offset = array.as_ptr() as usize - raw.as_ptr() as usize;
        let control_len = bytes.len() - array.len() + 2;
        if control_len > MAX_INDEX_BYTES {
            return Ok(None);
        }
        // Preserve every top-level field outside the exact messages array, so
        // missing/duplicate fields and the existing runtime overlay keep their semantics.
        let mut control = Vec::with_capacity(control_len);
        control.extend_from_slice(&bytes[..offset]);
        control.extend_from_slice(b"[]");
        control.extend_from_slice(&bytes[offset + array.len()..]);
        let mut main: Session = serde_json::from_slice(&control).map_err(io::Error::other)?;
        if main.pending_question.is_some() {
            return Ok(None);
        }
        main.provider_transcript = Default::default();
        let mut serialized = BoundedBytes::new(MAX_INDEX_BYTES);
        if serde_json::to_writer(&mut serialized, &main).is_err() {
            return Ok(None);
        }
        let control = serialized.into_boxed_slice();
        // The logical '[' precedes the first physical row. Subsequent
        // delimiters are one byte in both layouts. Quoted legacy fragments
        // have different offsets, so those use the canonical loader.
        let (messages, source_start) = match messages {
            Some((file, len)) if len == array.len() as u64 - 1 => {
                (Some(file), array.as_ptr() as usize + 1)
            }
            Some(_) => return Ok(None),
            None => (None, raw.as_ptr() as usize),
        };
        let visitor = VisibleRecords {
            source_start,
            capacity: (MAX_INDEX_BYTES - control.len()) / size_of::<Record>(),
        };
        let Some(visible) = serde_json::Deserializer::from_str(array)
            .deserialize_seq(visitor)
            .map_err(io::Error::other)?
        else {
            return Ok(None);
        };
        tracing::debug!(target: "bamboo.history_io", phase = "index_build",
            main_bytes = bytes.len(), visible_rows = visible.len(), "indexed committed session history");
        Ok(Some(Arc::new(Self {
            _generation: generation,
            messages,
            logs,
            pinned,
            #[cfg(target_os = "macos")]
            watch,
            cache_id: Uuid::new_v4(),
            control,
            visible: visible.into_boxed_slice(),
        })))
    }

    fn records(&self, end: usize, limit: usize) -> &[Record] {
        let Some(boundary) = self.visible.get(end) else {
            return &[];
        };
        if end == 0 || boundary.group_start as usize != end {
            return &[];
        }
        let start = self.visible[end.saturating_sub(limit)].group_start as usize;
        &self.visible[start..=end]
    }

    fn read(self: &Arc<Self>, file: &mut File, end: usize, limit: usize) -> io::Result<Selected> {
        let mut log = self.messages.as_ref().map(File::try_clone).transpose()?;
        let file = log.as_mut().unwrap_or(file);
        let rows = self.records(end, limit);
        let mut messages = Vec::with_capacity(rows.len());
        if let (Some(first), Some(last)) = (rows.first(), rows.last()) {
            let offset = first.offset as usize;
            let span = last.end() - offset;
            let record_bytes: usize = rows.iter().map(|r| r.len as usize).sum();
            // Coalesce adjacent records. A large hidden tool result between visible
            // rows must not force a large read or enter a cached page.
            if span <= MAX_CACHED_PAGE && span - record_bytes <= 4096 {
                let key = (self.cache_id, end + 1 - rows.len(), end);
                let bytes = PAGES.get_or_insert_with(&key, || {
                    let mut bytes = vec![0; span];
                    read_at(file, offset, &mut bytes)?;
                    Ok::<_, io::Error>(Arc::from(bytes.into_boxed_slice()))
                })?;
                for row in rows {
                    messages.push(decode_message(
                        &bytes[row.offset as usize - offset..row.end() - offset],
                    )?);
                }
            } else {
                let mut bytes = Vec::new();
                for row in rows {
                    bytes.resize(row.len as usize, 0);
                    read_at(file, row.offset as usize, &mut bytes)?;
                    messages.push(decode_message(&bytes)?);
                }
            }
        }
        Ok(Selected {
            index: Arc::clone(self),
            control: serde_json::from_slice(&self.control).map_err(io::Error::other)?,
            total: self.visible.len(),
            messages,
        })
    }
}

fn decode_message(bytes: &[u8]) -> io::Result<Message> {
    serde_json::from_slice(bytes).map_err(io::Error::other)
}

fn read_at(file: &mut File, offset: usize, bytes: &mut [u8]) -> io::Result<()> {
    // Every request owns its opened handle; no shared seek cursor across readers.
    #[cfg(unix)]
    std::os::unix::fs::FileExt::read_exact_at(file, bytes, offset as u64)?;
    #[cfg(not(unix))]
    {
        use std::io::{Seek, SeekFrom};
        file.seek(SeekFrom::Start(offset as u64))?;
        file.read_exact(bytes)?;
    }
    tracing::debug!(target: "bamboo.history_io", phase = "range_read", offset,
        read_bytes = bytes.len(), "read committed message records");
    Ok(())
}

struct Selected {
    index: Arc<HistoryIndex>,
    control: Session,
    total: usize,
    // Includes the first occurrence outside the requested page to verify the cursor.
    messages: Vec<Message>,
}

fn select(
    path: &Path,
    version: FileVersion,
    end: usize,
    limit: usize,
) -> io::Result<Option<Selected>> {
    let mut options = File::options();
    options.read(true);
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let mut file = options.open(path)?;
    if opened_file_version(&file) != Some(version) {
        return Ok(None);
    }
    let key = (path.to_owned(), version);
    let Some(index) =
        INDEX.get_or_insert_with(&key, || HistoryIndex::build(path, &mut file, version))?
    else {
        return Ok(None);
    };
    if !index.is_current(opened_file_version(&file), version) {
        INDEX.remove_if(&key, |entry| {
            entry.as_ref().is_some_and(|e| Arc::ptr_eq(e, &index))
        });
        return Ok(None);
    }
    index.read(&mut file, end, limit).map(Some)
}

impl SessionStoreV2 {
    pub(super) async fn read_history_before(
        &self,
        id: &str,
        end: usize,
        limit: usize,
    ) -> io::Result<Option<SessionHistoryBefore>> {
        validate_session_id(id)?;
        // Windows uses the canonical loader without opening/pinning an extra Main.
        let path = if cfg!(unix) {
            self.session_json_path(id).await?
        } else {
            None
        };
        let staged = match path {
            Some(path) => stage_page(path, end, limit).await?,
            None => None,
        };
        let _gate = self.lock_runtime_task_sidecar_shared().await?;
        if let Some((path, version, page)) = staged {
            if self.session_json_path(id).await?.as_ref() == Some(&path) {
                let current = self.finish_session_read(id, page.control).await;
                if page.index.is_current(file_version(&path).await, version) {
                    return current.map(|session| {
                        session.map(|session| {
                            SessionHistoryBefore::from_records(session, page.total, page.messages)
                        })
                    });
                }
            }
        }
        // Replacements, unsupported encodings and I/O errors use the original
        // canonical loader, including its missing/corrupt semantics.
        Ok(self
            .load_session_unlocked(id)
            .await?
            .map(|session| SessionHistoryBefore::from_session(session, end, limit)))
    }
}

// Never hold a persistence gate while the shared index or page bytes are filled.
async fn stage_page(
    path: PathBuf,
    end: usize,
    limit: usize,
) -> io::Result<Option<(PathBuf, FileVersion, Selected)>> {
    let Some(version) = file_version(&path)
        .await
        .filter(FileVersion::can_cache_main)
    else {
        return Ok(None);
    };
    Ok(tokio::task::spawn_blocking(move || {
        select(&path, version, end, limit)
            .ok()
            .flatten()
            .map(|page| (path, version, page))
    })
    .await?)
}

#[cfg(test)]
mod tests;
