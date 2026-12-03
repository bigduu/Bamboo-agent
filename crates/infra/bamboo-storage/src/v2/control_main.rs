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

use super::recent_history::{opened_file_version, FileVersion};
use super::{cold_main, compact_main};

const CACHE_BYTES: usize = 4 * 1024 * 1024;
const MAX_CONTROL_BYTES: usize = 256 * 1024;

struct Entry {
    // Keep the inode alive so a later file cannot recycle its identity.
    _generation: File,
    #[cfg(target_os = "macos")]
    watch: change_watch::ChangeWatch,
    bytes: Arc<Vec<u8>>,
}

impl Entry {
    fn unchanged(&self) -> bool {
        #[cfg(target_os = "macos")]
        {
            self.watch.unchanged()
        }
        #[cfg(not(target_os = "macos"))]
        {
            true
        }
    }
}

#[cfg(target_os = "macos")]
mod change_watch;
#[cfg(target_os = "macos")]
pub(super) use change_watch::ChangeWatch;

#[derive(Clone)]
struct EntryWeight;

impl Weighter<(PathBuf, FileVersion), Arc<Entry>> for EntryWeight {
    fn weight(&self, key: &(PathBuf, FileVersion), entry: &Arc<Entry>) -> u64 {
        // Limit retained descriptors and unlinked Main bytes as well as heap.
        (entry.bytes.capacity() as u64)
            .max(key.1.len.div_ceil(64))
            .max((CACHE_BYTES / 64) as u64)
    }
}

static CACHE: LazyLock<Cache<(PathBuf, FileVersion), Arc<Entry>, EntryWeight>> =
    LazyLock::new(|| Cache::with_weighter(64, CACHE_BYTES as u64, EntryWeight));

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

fn validated(file: &mut File) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let stored_bytes = bytes.len();
    let bytes = cold_main::decode(bytes)?;
    compact_main::validate_full_main(&bytes)?;
    tracing::trace!(target: "bamboo.control_io", phase = "full_read", stored_bytes,
        logical_bytes = bytes.len(), "validated canonical Main for a control read");
    Ok(bytes)
}

pub(super) async fn read(path: &Path) -> io::Result<Arc<Vec<u8>>> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut file = File::open(&path)?;
        let version = opened_file_version(&file)
            .filter(|v| v.len <= cold_main::MAX_ARCHIVE_MAIN_BYTES as u64 && v.can_cache_main());
        let Some(version) = version else {
            return validated(&mut file).map(Arc::new);
        };
        let key = (path, version);
        match CACHE.get_value_or_guard(&key, None) {
            GuardResult::Value(entry)
                if opened_file_version(&file) == Some(version) && entry.unchanged() =>
            {
                tracing::trace!(target: "bamboo.control_io", phase = "hit", main_bytes = version.len,
                    control_bytes = entry.bytes.len(), "reused validated Main control fields");
                Ok(Arc::clone(&entry.bytes))
            }
            GuardResult::Guard(guard) => {
                #[cfg(target_os = "macos")]
                let Some(watch) = change_watch::ChangeWatch::start(&file) else {
                    return validated(&mut file).map(Arc::new);
                };
                let full = validated(&mut file)?;
                #[cfg(target_os = "macos")]
                let changed = !watch.unchanged();
                #[cfg(not(target_os = "macos"))]
                let changed = false;
                if changed || opened_file_version(&file) != Some(version) {
                    return validated(&mut File::open(&key.0)?).map(Arc::new);
                }
                if let Some(control) = projection(&full) {
                    tracing::debug!(target: "bamboo.control_io", phase = "fill", main_bytes = version.len,
                        control_bytes = control.len(), "projected validated Main control fields");
                    let bytes = Arc::new(control);
                    let _ = guard.insert(Arc::new(Entry {
                        _generation: file,
                        #[cfg(target_os = "macos")]
                        watch,
                        bytes: bytes.clone(),
                    }));
                    return Ok(bytes);
                }
                Ok(Arc::new(full))
            }
            _ => validated(&mut file).map(Arc::new),
        }
    })
    .await?
}

#[cfg(test)]
mod tests;
