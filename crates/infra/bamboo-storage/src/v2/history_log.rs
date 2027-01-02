//! JSONL transcripts. Main is the commit point for BOTH streams and the Inbox
//! cursor. A reader uses exactly the committed prefix, never the physical EOF.
//! All mutations run inside the existing physical session writer.
use bamboo_domain::io_error::optional_io;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Weak};

use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use uuid::Uuid;

use super::cold_main;

pub(super) fn is_main(path: &Path) -> bool {
    path.file_name().is_some_and(|name| name == "session.json")
}

pub(crate) fn save_legacy(path: &Path, bytes: &[u8]) -> io::Result<()> {
    super::replace_blocking(path, bytes, Some(prepare(path, bytes)?), |_| Ok(()))
}
pub(crate) fn delete_legacy(path: &Path) -> io::Result<bool> {
    let Some(bytes) = optional_io(fs::read(path))? else {
        return Ok(false);
    };
    let mut logs = Vec::new();
    // Explicit deletion also works for damaged legacy files. Only follow
    // well-formed, locally derived generation names when removing logs.
    for (kind, value) in fields(&bytes).unwrap_or_default() {
        if let Ok(Some(prefix)) = reference(value) {
            logs.push(kind.path(path, prefix.generation));
        }
    }
    fs::remove_file(path)?;
    super::sync_parent_directory_entry_blocking(path)?;
    for log in logs {
        match fs::remove_file(log) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(true)
}

fn invalid() -> io::Error {
    crate::invalid_data("invalid committed JSONL history")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prefix {
    #[serde(rename = "_bamboo_jsonl_v1")]
    generation: Uuid,
    bytes: u64,
    sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tail: Option<Tail>,
}

// Keep a bounded, checked suffix inside the Main transaction. Ordinary full
// saves and rollovers move it into the physical JSONL stream. The raw prefix
// remains independently readable while a replacement is in flight.
const MAX_TAIL: usize = 64 * 1024;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Tail {
    rows: String,
    sha256: String,
}
impl Tail {
    fn digest(prefix: &Prefix, rows: &[u8]) -> String {
        let mut hash = Context::new(&SHA256);
        hash.update(prefix.generation.as_bytes());
        hash.update(prefix.sha256.as_bytes());
        hash.update(rows);
        checksum(&hash)
    }
}

#[derive(Deserialize)]
struct Payload<Messages, Groups = Messages> {
    messages: Option<Messages>,
    provider_transcript: Option<Native<Groups>>,
}

#[derive(Deserialize)]
struct Native<Groups> {
    groups: Option<Groups>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Stream {
    Messages,
    Provider,
}

impl Stream {
    fn path(self, main: &Path, generation: Uuid) -> PathBuf {
        let name = match self {
            Self::Messages => "messages",
            Self::Provider => "provider",
        };
        main.with_extension(format!("{name}-{generation}.jsonl"))
    }
}

pub(super) fn is_log(name: &str) -> bool {
    ["session.messages-", "session.provider-"]
        .iter()
        .any(|stem| {
            name.strip_prefix(stem)
                .and_then(|tail| tail.strip_suffix(".jsonl"))
                .is_some_and(|id| Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id))
        })
}

fn fields(bytes: &[u8]) -> io::Result<Vec<(Stream, &RawValue)>> {
    let payload: Payload<&RawValue> = serde_json::from_slice(bytes)?;
    let mut fields = Vec::with_capacity(2);
    if let Some(value) = payload.messages {
        fields.push((Stream::Messages, value));
    }
    if let Some(value) = payload.provider_transcript.and_then(|p| p.groups) {
        fields.push((Stream::Provider, value));
    }
    fields.sort_by_key(|(_, v)| v.get().as_ptr() as usize);
    Ok(fields)
}

fn reference(raw: &RawValue) -> io::Result<Option<Prefix>> {
    if raw.get().starts_with('{') && raw.get().contains("\"_bamboo_jsonl_v1\"") {
        let prefix: Prefix = serde_json::from_str(raw.get())?;
        if prefix.bytes == 0 {
            return Err(invalid());
        }
        if let Some(tail) = &prefix.tail {
            if tail.rows.len() > MAX_TAIL
                || !tail.rows.ends_with('\n')
                || Tail::digest(&prefix, tail.rows.as_bytes()) != tail.sha256
            {
                return Err(invalid());
            }
        }
        Ok(Some(prefix))
    } else {
        Ok(None)
    }
}

pub(super) fn open(path: &Path, append: bool) -> io::Result<File> {
    let mut options = File::options();
    options.read(true).write(append);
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
    #[cfg(all(test, unix))]
    if !append && is_main(path) {
        tests::replace_open_main(path, false)?;
    }
    let file = options.open(path).map_err(|e| {
        if e.kind() == io::ErrorKind::NotFound {
            invalid()
        } else {
            e
        }
    })?;
    #[cfg(all(test, unix))]
    if !append && is_main(path) {
        tests::replace_open_main(path, true)?;
    }
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(invalid());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 {
            return Err(invalid());
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if meta.file_attributes()
            & windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT
            != 0
        {
            return Err(invalid());
        }
    }
    Ok(file)
}

struct WriteArray<'a> {
    stream: Stream,
    raw: &'a str,
    items: Vec<&'a RawValue>,
}

// Reads can encounter manifests. Writes borrow both streams' rows during
// the initial scan, except for the literal placeholder of preencoded messages.
fn write_arrays(bytes: &[u8], preencoded: bool) -> io::Result<Vec<WriteArray<'_>>> {
    let mut arrays = Vec::with_capacity(2);
    let (messages, provider) = if preencoded {
        let payload: Payload<&RawValue, Vec<&RawValue>> = serde_json::from_slice(bytes)?;
        let raw = payload.messages.ok_or_else(invalid)?.get();
        if raw != "[]" {
            return Err(invalid());
        }
        arrays.push(WriteArray {
            stream: Stream::Messages,
            raw,
            items: Vec::new(),
        });
        (None, payload.provider_transcript)
    } else {
        let payload: Payload<Vec<&RawValue>> = serde_json::from_slice(bytes)?;
        (payload.messages, payload.provider_transcript)
    };
    for (stream, items) in [
        (Stream::Messages, messages),
        (Stream::Provider, provider.and_then(|p| p.groups)),
    ] {
        let Some(items) = items else { continue };
        // An empty array stays inline. For nonempty arrays Serde gives us
        // the exact outer item spans, excluding the surrounding whitespace.
        if let (Some(first), Some(last)) = (items.first(), items.last()) {
            let begin = first.get().as_ptr() as usize - bytes.as_ptr() as usize;
            let end = last.get().as_ptr() as usize - bytes.as_ptr() as usize + last.get().len();
            let left = memchr::memrchr(b'[', &bytes[..begin]).ok_or_else(invalid)?;
            let right = end + memchr::memchr(b']', &bytes[end..]).ok_or_else(invalid)?;
            arrays.push(WriteArray {
                stream,
                raw: std::str::from_utf8(&bytes[left..=right]).map_err(|_| invalid())?,
                items,
            });
        }
    }
    arrays.sort_by_key(|array| array.raw.as_ptr());
    Ok(arrays)
}

// Normal rows are literal JSON objects. Preserve the exact syntax of older
// multiline entries and unknown fields for the byte-preserving Actor ports.
// A string row quotes the original fragment including any surrounding space.
fn lines(array: &str, items: &[&RawValue]) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(array.len());
    let mut start = 1;
    for (index, item) in items.iter().enumerate() {
        let value = item.get();
        if !value.starts_with('{') {
            return Err(invalid());
        }
        let end = if let Some(next) = items.get(index + 1) {
            let next_start = next.get().as_ptr() as usize - array.as_ptr() as usize;
            let current_end = value.as_ptr() as usize - array.as_ptr() as usize + value.len();
            current_end
                + array[current_end..next_start]
                    .find(',')
                    .ok_or_else(invalid)?
        } else {
            array.len() - 1
        };
        let fragment = &array[start..end];
        if memchr::memchr2(b'\n', b'\r', fragment.as_bytes()).is_some() {
            serde_json::to_writer(&mut out, fragment)?;
        } else {
            out.extend_from_slice(fragment.as_bytes());
        }
        out.push(b'\n');
        start = end + 1;
    }
    Ok(out)
}

// A fresh byte comparison is mandatory even on a hot hit. Cache the
// unfinished SHA state so an exact append only hashes its new rows.
struct Verified {
    rows: CachedRows,
    hash: Context,
}

// A hot writer can lend its already budgeted snapshot to the append
// cache. Only borrow through the generation that owns the byte permit.
enum CachedRows {
    Owned(Vec<u8>),
    Writer {
        proof: Weak<super::control_main::CheckedMain>,
        stream: usize,
        len: usize,
    },
}

impl CachedRows {
    fn matches(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Owned(rows) => rows == bytes,
            Self::Writer { proof, stream, len } => {
                bytes.len() == *len
                    && proof
                        .upgrade()
                        .is_some_and(|main| main.matches_rows(*stream, bytes))
            }
        }
    }
}

#[derive(Clone)]
struct Weight;
impl quick_cache::Weighter<Uuid, Arc<Verified>> for Weight {
    fn weight(&self, _: &Uuid, entry: &Arc<Verified>) -> u64 {
        match &entry.rows {
            CachedRows::Owned(bytes) => bytes.capacity() as u64,
            CachedRows::Writer { len, .. } => *len as u64,
        }
    }
}
const HISTORY_CACHE_BYTES: usize = 48 * 1024 * 1024;

// The first argument estimates the item count for sharding. The actual
// admission and eviction budget charges owned capacity or borrowed row bytes.
static RECENT: LazyLock<quick_cache::sync::Cache<Uuid, Arc<Verified>, Weight>> =
    LazyLock::new(|| {
        quick_cache::sync::Cache::with_weighter(4, HISTORY_CACHE_BYTES as u64, Weight)
    });

fn checksum(hash: &Context) -> String {
    hex::encode(hash.clone().finish().as_ref())
}
fn verified(prefix: &Prefix, bytes: &[u8]) -> Option<Arc<Verified>> {
    RECENT
        .get(&prefix.generation)
        .filter(|e| e.rows.matches(bytes) && checksum(&e.hash) == prefix.sha256)
}
fn remember(generation: Uuid, bytes: Vec<u8>, hash: Context) -> Prefix {
    let prefix = Prefix {
        generation,
        bytes: bytes.len() as u64,
        sha256: checksum(&hash),
        tail: None,
    };
    cache_rows(generation, bytes, hash);
    prefix
}

// Escaping quotes and newlines can double the allocation beyond the row
// budget even when the serialized transcript still fits. Compact only on
// this miss path and charge the capacity the allocator actually returns.
fn rows_for_cache(mut bytes: Vec<u8>, budget: usize) -> Option<Vec<u8>> {
    let eligible = 64 * 1024..=budget;
    if bytes.capacity() > budget && eligible.contains(&bytes.len()) {
        bytes.shrink_to_fit();
    }
    eligible.contains(&bytes.capacity()).then_some(bytes)
}

fn cache_rows(generation: Uuid, bytes: Vec<u8>, hash: Context) {
    if let Some(bytes) = rows_for_cache(bytes, HISTORY_CACHE_BYTES) {
        RECENT.insert(
            generation,
            Arc::new(Verified {
                rows: CachedRows::Owned(bytes),
                hash,
            }),
        );
    }
}

#[cfg(test)]
thread_local! {
    // Count successful hydrated reads separately from fresh fence reads.
    pub(super) static PREFIX_READS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

fn read_array(
    file: &mut File,
    prefix: &Prefix,
    out: &mut Vec<u8>,
    limit: usize,
    trailing: usize,
    capture: bool,
) -> io::Result<Option<PhysicalRows>> {
    let len = usize::try_from(prefix.bytes).map_err(|_| invalid())?;
    if file.metadata()?.len() < prefix.bytes {
        return Err(invalid());
    }
    if len.saturating_add(prefix.tail.as_ref().map_or(0, |t| t.rows.len()))
        > limit.saturating_sub(out.len())
    {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    // Avoid rounding a 35 MiB transcript up past the 64 MiB proof budget.
    // Keep room for the suffix of Main as well as the logical opening '['.
    out.try_reserve_exact(
        len.checked_add(trailing)
            .and_then(|n| n.checked_add(1))
            .ok_or_else(invalid)?,
    )
    .map_err(io::Error::other)?;
    out.push(b'[');
    let start = out.len();
    file.take(prefix.bytes).read_to_end(out)?;
    #[cfg(test)]
    {
        let (cold, hot) = PREFIX_READS.get();
        PREFIX_READS.set((cold + 1, hot));
    }
    if out.len() - start != len || out.last() != Some(&b'\n') {
        return Err(invalid());
    }
    let hit = verified(prefix, &out[start..]);
    if hit.is_none()
        && hex::encode(ring::digest::digest(&SHA256, &out[start..]).as_ref()) != prefix.sha256
    {
        return Err(invalid());
    }
    let mut rows = (capture && u32::try_from(len).is_ok()).then(|| PhysicalRows {
        start,
        ends: Vec::new(),
    });
    let physical_end = out.len();
    if let Some(tail) = &prefix.tail {
        out.extend_from_slice(tail.rows.as_bytes());
    }
    let mut cursor = start;
    let mut dest = start;
    while cursor < out.len() {
        let end = cursor + memchr::memchr(b'\n', &out[cursor..]).ok_or_else(invalid)?;
        let row = &out[cursor..end];
        if cursor < physical_end {
            if let Some(layout) = &mut rows {
                // A quoted fragment is not a one-byte delimiter substitution.
                // Cap temporary layout memory at 1 MiB per stream even on
                // malformed inputs. These prefixes use the digest path.
                if row.first() == Some(&b'"') || layout.ends.len() == 256 * 1024 {
                    rows = None;
                } else {
                    layout.ends.push((end - start) as u32);
                }
            }
        }
        if row.first() == Some(&b'"') {
            let fragment: String = serde_json::from_slice(row)?;
            if !serde_json::from_str::<&RawValue>(&fragment)?
                .get()
                .starts_with('{')
            {
                return Err(invalid());
            }
            out[dest..dest + fragment.len()].copy_from_slice(fragment.as_bytes());
            dest += fragment.len();
        } else {
            if (hit.is_none() || cursor >= physical_end)
                && !serde_json::from_slice::<&RawValue>(row)?
                    .get()
                    .starts_with('{')
            {
                return Err(invalid());
            }
            if dest != cursor {
                out.copy_within(cursor..end, dest);
            }
            dest += end - cursor;
        }
        cursor = end + 1;
        out[dest] = if cursor == out.len() { b']' } else { b',' };
        dest += 1;
    }
    out.truncate(dest);
    Ok(rows)
}

#[derive(Debug, thiserror::Error)]
#[error("session history changed repeatedly during the read")]
pub(super) struct HistoryReplaced;

pub(super) const MAX_REPLACEMENTS: usize = 3;

pub(super) fn history_was_replaced(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|cause| cause.is::<HistoryReplaced>())
}

// A current read can straddle a durable replacement: Main was read before
// rename, but the old generation was retired before we could open it.
// Snapshot, index and writer reads must stay tied to their original bytes.
pub(super) fn hydrate_current(main: &Path, bytes: Vec<u8>, limit: usize) -> io::Result<Vec<u8>> {
    Ok(hydrate_snapshot(main, bytes, limit)?.bytes)
}

/// The range, if present, is the logical top-level messages array produced
/// by this read. It never describes an inline field or the provider stream.
pub(super) struct Hydrated {
    /// Original manifest when hydration replaced references with rows. When
    /// there were no substitutions, bytes itself is the manifest.
    pub(super) manifest: Option<Vec<u8>>,
    pub(super) bytes: Vec<u8>,
    pub(super) messages: Option<(Uuid, std::ops::Range<usize>)>,
}

pub(super) fn hydrate_snapshot(
    main: &Path,
    mut bytes: Vec<u8>,
    limit: usize,
) -> io::Result<Hydrated> {
    let mut replacements = 0;
    loop {
        #[cfg(test)]
        tests::publish_next_revision(main)?;
        let mut failed_open = None;
        let result = hydrate_inner(
            main,
            bytes,
            limit,
            |_, _, _, _| {},
            None,
            |path| failed_open = Some(path.to_owned()),
        );
        let (Err(error), Some(log)) = (&result, failed_open) else {
            return result;
        };
        if error.kind() != io::ErrorKind::InvalidData
            || !matches!(fs::symlink_metadata(&log), Err(e) if e.kind() == io::ErrorKind::NotFound)
        {
            return result;
        }

        // A missing log is corruption unless the new Main dropped its reference.
        // Rebuild both streams from that one Main, retaining the caller's limit.
        bytes = cold_main::read_plain(main, limit)?;
        for (kind, raw) in fields(&bytes)? {
            if reference(raw)?.is_some_and(|prefix| kind.path(main, prefix.generation) == log) {
                return result;
            }
        }
        // Only signal contention after proving the current Main no longer
        // references the missing generation, even on the last attempt.
        if replacements == MAX_REPLACEMENTS {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, HistoryReplaced));
        }
        replacements += 1;
    }
}

pub(crate) fn hydrate(main: &Path, bytes: Vec<u8>, limit: usize) -> io::Result<Vec<u8>> {
    hydrate_observed(main, bytes, limit, |_, _, _, _| {})
}

pub(super) fn hydrate_observed(
    main: &Path,
    bytes: Vec<u8>,
    limit: usize,
    observe: impl FnMut(Stream, &Path, &File, u64),
) -> io::Result<Vec<u8>> {
    Ok(hydrate_inner(main, bytes, limit, observe, None, |_| {})?.bytes)
}

// JSONL objects occupy the same bytes in the hydrated snapshot, except
// their line feeds have become ',' or ']'. Keep the positions of those
// substitutions instead of retaining a second copy of the transcript.
struct PhysicalRows {
    start: usize,
    ends: Vec<u32>,
}

pub(super) struct CheckedLog {
    generation: Uuid,
    path: PathBuf,
    len: usize,
    sha256: String,
    rows: Option<PhysicalRows>,
}
impl CheckedLog {
    pub(super) fn share_rows(&self, proof: &Arc<super::control_main::CheckedMain>, stream: usize) {
        if self.len < 64 * 1024 || self.rows.is_none() {
            return;
        }
        let Some(current) = RECENT.get(&self.generation) else {
            return;
        };
        if checksum(&current.hash) != self.sha256 {
            return;
        }
        let shared = Arc::new(Verified {
            rows: CachedRows::Writer {
                proof: Arc::downgrade(proof),
                stream,
                len: self.len,
            },
            hash: current.hash.clone(),
        });
        // A concurrent append may have advanced the generation. Never
        // replace its state. No I/O or byte comparisons under the cache lock.
        let _ = RECENT.entry(
            &self.generation,
            Some(std::time::Duration::ZERO),
            |_, entry| {
                if Arc::ptr_eq(entry, &current) {
                    *entry = shared;
                }
                quick_cache::sync::EntryAction::Retain(())
            },
        );
    }

    pub(super) fn matches_rows(&self, snapshot: &[u8], physical: &[u8]) -> bool {
        let Some(rows) = &self.rows else { return false };
        let Some(head) = snapshot.get(rows.start..rows.start + self.len) else {
            return false;
        };
        let mut from = 0;
        for &offset in &rows.ends {
            let end = offset as usize;
            if physical.get(end) != Some(&b'\n') || physical[from..end] != head[from..end] {
                return false;
            }
            from = end + 1;
        }
        from == physical.len()
    }

    pub(super) fn current(&self, snapshot: Option<&[u8]>) -> io::Result<bool> {
        #[cfg(test)]
        {
            let (cold, hot) = PREFIX_READS.get();
            PREFIX_READS.set((cold, hot + 1));
        }
        let mut file = open(&self.path, false)?;
        if let Some(bytes) = snapshot {
            let rows = self.rows.as_ref().ok_or_else(invalid)?;
            let head = bytes
                .get(rows.start..rows.start + self.len)
                .ok_or_else(invalid)?;
            return matches_prefix(&mut file, head, &rows.ends);
        }
        // A small fields-only proof still verifies every committed byte
        // against the same digest as read_array. Never consume a staged tail.
        let mut hash = Context::new(&SHA256);
        let mut remaining = self.len;
        let mut buf = vec![0; self.len.min(128 * 1024)];
        while remaining != 0 {
            let count = remaining.min(buf.len());
            file.read_exact(&mut buf[..count])?;
            hash.update(&buf[..count]);
            remaining -= count;
        }
        Ok(checksum(&hash) == self.sha256)
    }
    pub(super) fn committed_len(&self) -> usize {
        self.len
    }
    pub(super) fn weight(&self) -> usize {
        self.path.capacity() + self.sha256.capacity()
    }
    pub(super) fn layout_weight(&self) -> Option<usize> {
        Some(self.rows.as_ref()?.ends.capacity() * std::mem::size_of::<u32>())
    }
    pub(super) fn discard_layout(&mut self) {
        self.rows = None;
    }
}
fn matches_prefix(file: &mut File, head: &[u8], mut ends: &[u32]) -> io::Result<bool> {
    let mut buf = vec![0; head.len().clamp(1, 128 * 1024)];
    let mut start = 0;
    for part in head.chunks(buf.len()) {
        file.read_exact(&mut buf[..part.len()])?;
        while let Some((&end, rest)) = ends.split_first() {
            let offset = end as usize - start;
            if offset >= part.len() {
                break;
            }
            // Reject a changed newline even if the replacement happens to
            // equal the punctuation in the hydrated representation.
            if buf[offset] != b'\n' {
                return Ok(false);
            }
            buf[offset] = part[offset];
            ends = rest;
        }
        if part != &buf[..part.len()] {
            return Ok(false);
        }
        start += part.len();
    }
    Ok(ends.is_empty())
}
pub(super) fn checked(
    main: &Path,
    bytes: Vec<u8>,
    logs: &mut Vec<CheckedLog>,
) -> io::Result<Vec<u8>> {
    Ok(hydrate_inner(main, bytes, usize::MAX, |_, _, _, _| {}, Some(logs), |_| {})?.bytes)
}
fn hydrate_inner(
    main: &Path,
    bytes: Vec<u8>,
    limit: usize,
    mut observe: impl FnMut(Stream, &Path, &File, u64),
    mut checked: Option<&mut Vec<CheckedLog>>,
    mut on_open_error: impl FnMut(&Path),
) -> io::Result<Hydrated> {
    let bytes = if !cold_main::is_archived(&bytes) && bytes.contains(&0) {
        super::checkpoint_log::decode(bytes, limit)?
    } else {
        bytes
    };
    if memchr::memmem::find(&bytes, b"_bamboo_jsonl_v1").is_none() {
        return Ok(Hydrated {
            manifest: None,
            bytes,
            messages: None,
        });
    }
    let mut result = Vec::new();
    let mut messages = None;
    let mut start = 0;
    for (kind, value) in fields(&bytes)? {
        let Some(prefix) = reference(value)? else {
            continue;
        };
        let offset = value.get().as_ptr() as usize - bytes.as_ptr() as usize;
        result.extend_from_slice(&bytes[start..offset]);
        let path = kind.path(main, prefix.generation);
        let mut file = open(&path, false).inspect_err(|_| on_open_error(&path))?;
        observe(kind, &path, &file, prefix.bytes);
        let array_start = result.len();
        let rows = read_array(
            &mut file,
            &prefix,
            &mut result,
            limit,
            bytes.len() - offset,
            checked.is_some(),
        )?;
        if kind == Stream::Messages {
            messages = Some((prefix.generation, array_start..result.len()));
        }
        if let Some(logs) = &mut checked {
            logs.push(CheckedLog {
                generation: prefix.generation,
                path,
                len: prefix.bytes as usize,
                sha256: prefix.sha256,
                rows,
            });
        }
        start = offset + value.get().len();
    }
    if start == 0 {
        return Ok(Hydrated {
            manifest: None,
            bytes,
            messages: None,
        });
    }
    result.extend_from_slice(&bytes[start..]);
    if result.len() > limit {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    Ok(Hydrated {
        manifest: Some(bytes),
        bytes: result,
        messages,
    })
}

// Caches of recent messages, status and recovery candidates must observe
// independent edits to either committed stream, even when Main is unchanged.
use super::recent_history::{opened_file_version, FileVersion};
pub(super) fn log_version(path: &Path) -> Option<FileVersion> {
    opened_file_version(&open(path, false).ok()?)
}
pub(super) type CommittedVersion = (FileVersion, [Option<FileVersion>; 2]);
pub(super) async fn committed_version(main: &Path) -> Option<CommittedVersion> {
    let path = main.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut file = File::open(&path).ok()?;
        let main = opened_file_version(&file)?;
        // Large inline sessions use the uncached loader until migration.
        if main.len > 2 * 1024 * 1024 {
            return None;
        }
        let mut logs = [None; 2];
        let mut bytes = Vec::with_capacity(main.len as usize);
        Read::by_ref(&mut file)
            .take(main.len)
            .read_to_end(&mut bytes)
            .ok()?;
        if !cold_main::is_archived(&bytes) {
            let bytes = cold_main::decode(bytes).ok()?;
            for (kind, raw) in fields(&bytes).ok()? {
                if let Some(prefix) = reference(raw).ok()? {
                    logs[kind as usize] = Some(log_version(&kind.path(&path, prefix.generation))?);
                }
            }
        }
        (opened_file_version(&file)? == main).then_some((main, logs))
    })
    .await
    .ok()?
}

pub(super) struct Pending {
    pub(super) main: Vec<u8>,
    created: Vec<PathBuf>,
    appended: Vec<(File, u64)>,
    retired: Vec<PathBuf>,
}
impl Drop for Pending {
    fn drop(&mut self) {
        for (file, len) in &self.appended {
            let _ = file.set_len(*len);
        }
        for path in &self.created {
            let _ = fs::remove_file(path);
        }
    }
}

impl Pending {
    // Must run immediately after rename, before any fallible hook or sync.
    pub(super) fn published(&mut self) {
        self.created.clear();
        self.appended.clear();
    }
    // Only a durable replacement can retire an older generation.
    pub(super) fn durable(self) {
        for path in &self.retired {
            let _ = fs::remove_file(path);
        }
    }

    fn stage_stream(
        &mut self,
        main: &Path,
        kind: Stream,
        old: Option<&Prefix>,
        mut data: Vec<u8>,
        inline_tail: bool,
    ) -> io::Result<Prefix> {
        if let Some(previous) = old {
            let len = usize::try_from(previous.bytes).map_err(|_| invalid())?;
            if let Some(head) = data.get(..len) {
                let cached = verified(previous, head);
                let mut hash = if let Some(hit) = &cached {
                    hit.hash.clone()
                } else {
                    let mut hash = Context::new(&SHA256);
                    hash.update(head);
                    hash
                };
                if checksum(&hash) == previous.sha256 {
                    let path = kind.path(main, previous.generation);
                    let mut file = open(&path, true)?;
                    if !matches_prefix(&mut file, head, &[])? {
                        return Err(invalid());
                    }
                    if file.metadata()?.len() != previous.bytes {
                        file.set_len(previous.bytes)?;
                    }
                    if len == data.len() || (inline_tail && data.len() - len <= MAX_TAIL) {
                        let suffix = &data[len..];
                        let tail = if suffix.is_empty() {
                            None
                        } else {
                            Some(Tail {
                                rows: std::str::from_utf8(suffix)
                                    .map_err(|_| invalid())?
                                    .to_owned(),
                                sha256: Tail::digest(previous, suffix),
                            })
                        };
                        // A cold writer may run many inline checkpoints before
                        // the first physical append. Seed the bounded cache
                        // from the verified rows already owned by this save.
                        if cached.is_none() {
                            data.truncate(len);
                            cache_rows(previous.generation, data, hash);
                        }
                        return Ok(Prefix {
                            generation: previous.generation,
                            bytes: previous.bytes,
                            sha256: previous.sha256.clone(),
                            tail,
                        });
                    }
                    self.appended.push((file.try_clone()?, previous.bytes));
                    file.write_all(&data[len..])?;
                    file.sync_all()?;
                    hash.update(&data[len..]);
                    return Ok(remember(previous.generation, data, hash));
                }
            }
        }
        let generation = Uuid::new_v4();
        let path = kind.path(main, generation);
        let mut file = File::create_new(&path)?;
        self.created.push(path);
        file.write_all(&data)?;
        file.sync_all()?;
        let mut hash = Context::new(&SHA256);
        hash.update(&data);
        Ok(remember(generation, data, hash))
    }
}

// Normal Root and Child checkpoints already have typed messages. Encode
// those directly as rows. The raw array decoder is reserved for callers
// that must preserve unknown fields and original syntax.
pub(super) fn encode_session(
    session: &mut bamboo_domain::Session,
) -> io::Result<(Vec<u8>, Vec<u8>)> {
    // Include the large text fields serialized alongside content. A short
    // answer can still carry a long tool call or a multipart attachment.
    // Allow for the JSON envelope of each message, part and call without
    // scanning the strings to count escapes.
    let capacity = session
        .messages
        .iter()
        .map(|m| {
            let mut bytes = m.content.len() + m.reasoning.as_ref().map_or(0, String::len) + 256;
            for part in m.content_parts.as_deref().unwrap_or_default() {
                bytes += 64
                    + match part {
                        bamboo_domain::MessagePart::Text { text } => text.len(),
                        bamboo_domain::MessagePart::ImageUrl { image_url } => image_url.url.len(),
                    };
            }
            for call in m.tool_calls.as_deref().unwrap_or_default() {
                bytes += 128 + call.function.arguments.len();
            }
            bytes
        })
        .sum();
    let mut rows = Vec::with_capacity(capacity);
    for message in &session.messages {
        serde_json::to_writer(&mut rows, message)?;
        rows.push(b'\n');
    }
    let messages = std::mem::take(&mut session.messages);
    let main = super::compact_main::serialize_main(session);
    session.messages = messages;
    Ok((main?, rows))
}

pub(super) fn prepare(main: &Path, bytes: &[u8]) -> io::Result<Pending> {
    prepare_with_rows(main, bytes, None)
}

pub(super) fn prepare_with_rows(
    main: &Path,
    bytes: &[u8],
    rows: Option<Vec<u8>>,
) -> io::Result<Pending> {
    prepare_transaction(main, bytes, rows, false)
}

pub(super) fn prepare_transaction(
    main: &Path,
    bytes: &[u8],
    rows: Option<Vec<u8>>,
    inline_tail: bool,
) -> io::Result<Pending> {
    let previous = match fs::symlink_metadata(main) {
        Ok(meta) if meta.is_file() => {
            let raw = fs::read(main)?;
            if cold_main::is_archived(&raw) {
                None
            } else {
                Some(cold_main::decode(raw)?)
            }
        }
        Ok(_) => return Err(invalid()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    prepare_against(main, bytes, rows, inline_tail, previous.as_deref())
}

// The incremental writer already validated the current generation on its
// open Main descriptor. Use that exact manifest to select the JSONL prefixes.
pub(super) fn prepare_against(
    main: &Path,
    bytes: &[u8],
    mut rows: Option<Vec<u8>>,
    inline_tail: bool,
    previous: Option<&[u8]>,
) -> io::Result<Pending> {
    let mut pending = Pending {
        main: Vec::new(),
        created: vec![],
        appended: vec![],
        retired: vec![],
    };
    let mut old = Vec::new();
    if let Some(previous) = previous {
        for (kind, value) in fields(previous)? {
            if let Some(prefix) = reference(value)? {
                old.push((kind, prefix));
            }
        }
    }
    let mut start = 0;
    if !cold_main::is_archived(bytes) {
        for array in write_arrays(bytes, rows.is_some())? {
            let kind = array.stream;
            let data = match kind {
                Stream::Messages if rows.is_some() => rows.take().ok_or_else(invalid)?,
                _ => lines(array.raw, &array.items)?,
            };
            if data.is_empty() {
                continue;
            }
            let pos = old.iter().position(|(k, _)| *k == kind);
            let prior = pos.map(|i| &old[i].1);
            let prefix = pending.stage_stream(main, kind, prior, data, inline_tail)?;
            if let Some(i) = pos {
                if old[i].1.generation == prefix.generation {
                    old.remove(i);
                }
            }
            let offset = array.raw.as_ptr() as usize - bytes.as_ptr() as usize;
            pending.main.extend_from_slice(&bytes[start..offset]);
            serde_json::to_writer(&mut pending.main, &prefix)?;
            start = offset + array.raw.len();
        }
    }
    if rows.is_some() {
        return Err(invalid());
    }
    pending.main.extend_from_slice(&bytes[start..]);
    pending.retired = old
        .into_iter()
        .map(|(kind, p)| kind.path(main, p.generation))
        .collect();
    if !pending.created.is_empty() {
        super::sync_parent_directory_entry_blocking(main)?;
    }
    Ok(pending)
}

#[cfg(test)]
mod tests;
