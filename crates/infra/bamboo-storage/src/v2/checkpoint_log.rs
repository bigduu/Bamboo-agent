//! Incremental Main checkpoints for an active ordinary Root. The complete
//! compact JSON snapshot is followed by independent Zstd deltas against that
//! immutable dictionary. No replay chain. JSONL stream prefixes in the newest
//! complete record still decide exactly which rows are visible.
//!
//! The bounded authority prefix must be byte-identical across all records.
//! Incomplete final appends are invisible. Complete corrupt records fail
//! closed. Normal publication, terminal saves and idle compaction replace the
//! entire generation atomically. Idle compaction retains bounded message
//! tails. A normal full save drains them before a downgrade.
use super::{compact_main, history_log, SessionLockWait, SessionStoreV2, StagedReplacement};
use ring::digest::{Context, SHA256};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 6] = b"\0BCKP1";
const HEADER: usize = MAGIC.len() + 8;
const HASH: usize = 32;
const MAX_MAIN: usize = 2 * 1024 * 1024;
const MAX_FILE: usize = 4 * 1024 * 1024;
const MAX_RECORDS: usize = 128;

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Main checkpoint log")
}

struct View<'a> {
    base: &'a [u8],
    last: Option<&'a [u8]>,
    end: usize,
    records: usize,
    verified_prefix: Context,
}

fn split(raw: &[u8]) -> io::Result<View<'_>> {
    let boundary = memchr::memchr(0, raw).unwrap_or(raw.len());
    let base = &raw[..boundary];
    if boundary != raw.len() && (base.len() > MAX_MAIN || raw.len() > MAX_FILE) {
        return Err(invalid());
    }
    let mut hash = Context::new(&SHA256);
    hash.update(base);
    let mut view = View {
        base,
        last: None,
        end: boundary,
        records: 0,
        verified_prefix: hash,
    };
    if boundary == raw.len() {
        return Ok(view);
    }
    let hash = &mut view.verified_prefix;
    while view.end < raw.len() {
        let bytes = &raw[view.end..];
        let n = bytes.len().min(MAGIC.len());
        if bytes[..n] != MAGIC[..n] || view.records >= MAX_RECORDS {
            return Err(invalid());
        }
        if bytes.len() < HEADER {
            break;
        }
        let length = u32::from_le_bytes(bytes[6..10].try_into().unwrap());
        let check = u32::from_le_bytes(bytes[10..14].try_into().unwrap());
        if length != !check || length == 0 || length as usize > MAX_MAIN {
            return Err(invalid());
        }
        let end = HEADER + length as usize;
        if bytes.len() < end + HASH {
            break;
        }
        hash.update(&bytes[..end]);
        if hash.clone().finish().as_ref() != &bytes[end..end + HASH] {
            return Err(invalid());
        }
        hash.update(&bytes[end..end + HASH]);
        view.last = Some(&bytes[HEADER..end]);
        view.end += end + HASH;
        view.records += 1;
    }
    Ok(view)
}

fn same_authority(base: &[u8], next: &[u8]) -> bool {
    compact_main::section_length(base).is_ok_and(|n| {
        n <= compact_main::SECTION_CAP && n <= base.len() && next.starts_with(&base[..n])
    })
}

pub(super) fn decode(raw: Vec<u8>, limit: usize) -> io::Result<Vec<u8>> {
    if !raw.contains(&0) {
        return Ok(raw);
    }
    decode_log(&raw, limit)
}

/// Decode a framed generation while retaining its original bytes for a
/// writer-local comparison. Plain JSON bypasses this path.
pub(super) fn decode_log(raw: &[u8], limit: usize) -> io::Result<Vec<u8>> {
    current(&split(raw)?, limit)
}

fn current(view: &View<'_>, limit: usize) -> io::Result<Vec<u8>> {
    let Some(patch) = view.last else {
        if compact_main::section_length(view.base).is_err() || view.base.len() > limit {
            return Err(invalid());
        }
        return Ok(view.base.to_vec());
    };
    let mut decoder = zstd::bulk::Decompressor::with_dictionary(view.base)?;
    decoder.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(22))?;
    let next = decoder
        .decompress(patch, limit.min(MAX_MAIN))
        .map_err(|_| invalid())?;
    if !same_authority(view.base, &next) {
        return Err(invalid());
    }
    Ok(next)
}

pub(super) struct Append {
    file: File,
    end: u64,
    record: Vec<u8>,
}

// A single generation supplies the last committed manifest, the dictionary,
// the validated prefix through the last complete frame, and the writable
// descriptor. Never include bytes from a torn suffix in the next checksum.
pub(super) fn prepare(
    path: &Path,
    bytes: &[u8],
    rows: Option<Vec<u8>>,
) -> io::Result<(history_log::Pending, Option<Append>)> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_file() {
        return Err(invalid());
    }
    let len = metadata.len();
    if len > MAX_FILE as u64 {
        return Ok((
            history_log::prepare_transaction(path, bytes, rows, true)?,
            None,
        ));
    }
    let mut file = history_log::open(path, true)?;
    let mut stored = Vec::with_capacity(len as usize + 1);
    Read::by_ref(&mut file)
        .take((MAX_FILE + 1) as u64)
        .read_to_end(&mut stored)?;
    if stored.len() > MAX_FILE {
        return Err(invalid());
    }
    if super::cold_main::is_archived(&stored) {
        return Ok((
            history_log::prepare_against(path, bytes, rows, true, None)?,
            None,
        ));
    }
    let view = split(&stored)?;
    let decoded;
    let previous = if stored.len() == view.base.len() {
        view.base
    } else {
        decoded = current(&view, MAX_MAIN)?;
        &decoded
    };
    let history = history_log::prepare_against(path, bytes, rows, true, Some(previous))?;
    let append = Append::from_view(file, view, &history.main)?;
    Ok((history, append))
}

impl Append {
    fn from_view(file: File, view: View<'_>, next: &[u8]) -> io::Result<Option<Self>> {
        if next.len() > MAX_MAIN
            || view.base.len() > MAX_MAIN
            || view.records >= MAX_RECORDS
            || !same_authority(view.base, next)
        {
            return Ok(None);
        }
        let patch = zstd::bulk::Compressor::with_dictionary(1, view.base)?.compress(next)?;
        if patch.len() + HEADER + HASH >= next.len()
            || view.end + HEADER + HASH + patch.len() > MAX_FILE
        {
            return Ok(None);
        }
        let mut record = Vec::with_capacity(HEADER + HASH + patch.len());
        let len = patch.len() as u32;
        record.extend_from_slice(MAGIC);
        record.extend_from_slice(&len.to_le_bytes());
        record.extend_from_slice(&(!len).to_le_bytes());
        record.extend_from_slice(&patch);
        let mut hash = view.verified_prefix;
        hash.update(&record);
        record.extend_from_slice(hash.finish().as_ref());
        Ok(Some(Self {
            file,
            end: view.end as u64,
            record,
        }))
    }

    pub(super) fn commit(
        mut self,
        mut history: history_log::Pending,
        mut hook: impl FnMut(super::DurableWritePhase) -> io::Result<()>,
    ) -> io::Result<()> {
        hook(super::DurableWritePhase::BeforeReplace)?;
        if self.file.metadata()?.len() != self.end {
            self.file.set_len(self.end)?;
        }
        self.file.seek(SeekFrom::Start(self.end))?;
        // Once append starts an I/O failure can be ambiguous. Do not roll
        // back a prefix referenced by an already readable complete record.
        // The next writer truncates unused JSONL and checkpoint tails.
        history.published();
        self.file.write_all(&self.record)?;
        hook(super::DurableWritePhase::AfterReplace)?;
        let sync_started = std::time::Instant::now();
        self.file.sync_all()?;
        tracing::debug!(
            target: "bamboo.session_persistence",
            phase = "checkpoint_append",
            delta_bytes = self.record.len(),
            manifest_bytes = history.main.len(),
            sync_us = sync_started.elapsed().as_micros() as u64,
            "incremental Main committed"
        );
        history.durable();
        Ok(())
    }
}

fn read_generation(path: &Path) -> io::Result<Vec<u8>> {
    let mut raw = Vec::new();
    history_log::open(path, false)?
        .take((MAX_FILE + 1) as u64)
        .read_to_end(&mut raw)?;
    if raw.len() > MAX_FILE {
        return Err(invalid());
    }
    Ok(raw)
}

/// Only a framed generation needs compaction. Keep the exact physical fence
/// and the decoded manifest together, local to the running projection worker.
/// The queue never owns either buffer.
pub(super) struct Compaction {
    original: Vec<u8>,
    manifest: Vec<u8>,
}

impl Compaction {
    pub(super) fn decode_for_projection(raw: Vec<u8>) -> io::Result<(Vec<u8>, Option<Self>)> {
        if !raw.contains(&0) || super::cold_main::is_archived(&raw) {
            return super::cold_main::decode(raw).map(|bytes| (bytes, None));
        }
        if raw.len() > MAX_FILE {
            return Err(invalid());
        }
        let manifest = decode_log(&raw, MAX_MAIN)?;
        Ok((
            manifest.clone(),
            Some(Self {
                original: raw,
                manifest,
            }),
        ))
    }

    // Stage outside the lock. Recheck revision and physical bytes under
    // the try-lock so a pending writer always takes priority.
    pub(super) async fn publish(
        self,
        lock: PathBuf,
        revision: PathBuf,
        expected: String,
    ) -> io::Result<()> {
        let main = revision.with_file_name("session.json");
        let path = main.clone();
        let Self { original, manifest } = self;
        let (staged, runtime) = tokio::task::spawn_blocking(move || -> io::Result<_> {
            // Materialize the sidecar outside the writer lock. A runtime-only
            // update can replace the link without changing the search revision.
            let side = path.with_file_name(super::RUNTIME_SIDECAR_FILE);
            let runtime = match read_generation(&side) {
                Ok(marker) if super::joint_runtime::linked(&marker) => {
                    let projection = super::joint_runtime::resolve_manifest(&manifest, &marker)?;
                    Some((
                        marker,
                        StagedReplacement::prepare(&side, &projection, None)?,
                    ))
                }
                _ => None,
            };
            Ok((StagedReplacement::prepare(&path, &manifest, None)?, runtime))
        })
        .await??;
        let guard =
            match SessionStoreV2::open_session_write_lock_file_at(lock, SessionLockWait::Try).await
            {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                result => result?,
            };
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let mut actual = Vec::new();
            history_log::open(&revision, false)?
                .take((expected.len() + 1) as u64)
                .read_to_end(&mut actual)?;
            if actual == expected.as_bytes() && read_generation(&main)? == original {
                if let Some((marker, side)) = runtime {
                    if read_generation(&side.path)? == marker {
                        side.publish(|_| Ok(()))?;
                    }
                }
                staged.publish(|_| Ok(()))?;
            }
            Ok(())
        })
        .await?
    }
}

#[cfg(test)]
mod tests {
    use super::super::{cold_main, durable_atomic_write_blocking, DurableWritePhase};
    use super::*;
    use bamboo_domain::{Message, Session};

    #[tokio::test]
    async fn incremental_compaction_respects_busy_and_replaced_generations() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let main = dir.path().join("session.json");
        let lock = dir.path().join("writer.lock");
        let revision = dir.path().join(super::super::SEARCH_INDEX_REVISION_FILE);
        std::fs::write(&revision, "current")?;
        let mut session = Session::new("active", "model");
        session.metadata.insert("key".into(), "value".repeat(500));
        session.add_message(Message::user("first"));
        durable_atomic_write_blocking(&main, &compact_main::serialize_main(&session)?, |_| Ok(()))?;
        session.add_message(Message::assistant("second", None));
        let expected = compact_main::serialize_main(&session)?;
        let (pending, append) = prepare(&main, &expected, None)?;
        append.unwrap().commit(pending, |_| Ok(()))?;
        let bytes = std::fs::read(&main)?;
        let run = |key: &str| {
            let (_, plan) = Compaction::decode_for_projection(bytes.clone()).unwrap();
            plan.unwrap()
                .publish(lock.clone(), revision.clone(), key.to_owned())
        };
        // A newer Main can appear even if the writer has not advanced the marker yet.
        std::fs::write(&main, &expected)?;
        run("current").await?;
        assert_eq!(std::fs::read(&main)?, expected);
        std::fs::write(&main, &bytes)?;
        run("stale").await?;
        assert_eq!(std::fs::read(&main)?, bytes);
        let held =
            SessionStoreV2::open_session_write_lock_file_at(lock.clone(), SessionLockWait::Wait)
                .await?;
        run("current").await?;
        assert_eq!(std::fs::read(&main)?, bytes);
        drop(held);
        run("current").await?;
        assert!(!std::fs::read(&main)?.contains(&0));
        assert_eq!(cold_main::read_blocking(&main, usize::MAX)?, expected);
        Ok(())
    }

    #[test]
    fn incremental_frames_recover_torn_writes_and_reject_corruption() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let main = dir.path().join("session.json");
        let mut session = Session::new("active", "model");
        session.add_message(Message::user("original"));
        session
            .metadata
            .insert("stable".into(), "payload".repeat(500));
        let serialize = |s: &Session| compact_main::serialize_main(s);
        let base = serialize(&session)?;
        durable_atomic_write_blocking(&main, &base, |_| Ok(()))?;
        let original = std::fs::read(&main)?;
        session.add_message(Message::assistant("committed", None));
        let next = serialize(&session)?;
        let (pending, append) = prepare(&main, &next, None)?;
        let append = append.unwrap();
        assert!(append.record.len() < pending.main.len() / 2);
        let mut partial = original.clone();
        partial.extend_from_slice(&append.record[..append.record.len() - 7]);
        std::fs::write(&main, &partial)?;
        assert_eq!(cold_main::read_blocking(&main, usize::MAX)?, base);
        append.commit(pending, |_| Ok(()))?;
        let first = std::fs::read(&main)?;
        assert!(first.starts_with(&original));
        assert_eq!(cold_main::read_blocking(&main, usize::MAX)?, next);
        session.add_message(Message::assistant("refused", None));
        let (pending, append) = prepare(&main, &serialize(&session)?, None)?;
        let append = append.unwrap();
        let error = append
            .commit(pending, |phase| {
                assert_eq!(phase, DurableWritePhase::BeforeReplace);
                Err(io::Error::other("owner lost"))
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "owner lost");
        assert_eq!(std::fs::read(&main)?, first);
        let (pending, append) = prepare(&main, &serialize(&session)?, None)?;
        let append = append.unwrap();
        for len in 0..append.record.len() {
            let mut torn = first.clone();
            torn.extend_from_slice(&append.record[..len]);
            assert_eq!(decode(torn, MAX_MAIN)?, decode(first.clone(), MAX_MAIN)?);
        }
        append.commit(pending, |_| Ok(()))?;
        let mut bytes = std::fs::read(&main)?;
        assert!(decode(bytes.clone(), 32).is_err());
        assert_eq!(
            cold_main::read_blocking(&main, usize::MAX)?,
            serialize(&session)?
        );
        bytes[original.len() + HEADER] ^= 1;
        assert!(decode(bytes, MAX_MAIN).is_err());
        session.title = "changed authority".to_string();
        assert!(prepare(&main, &serialize(&session)?, None)?.1.is_none());
        durable_atomic_write_blocking(&main, &serialize(&session)?, |_| Ok(()))?;
        assert!(!std::fs::read(&main)?.contains(&0));
        assert_eq!(
            cold_main::read_blocking(&main, usize::MAX)?,
            serialize(&session)?
        );
        Ok(())
    }

    #[test]
    fn staging_after_a_torn_suffix_extends_only_the_last_verified_frame() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let main = dir.path().join("session.json");
        let mut session = Session::new("retry", "model");
        session
            .metadata
            .insert("stable".into(), "payload".repeat(500));
        session.add_message(Message::user("original"));
        durable_atomic_write_blocking(&main, &compact_main::serialize_main(&session)?, |_| Ok(()))?;
        for i in 0..3 {
            session.add_message(Message::assistant(format!("step {i}"), None));
            let (bytes, rows) = history_log::encode_session(&mut session)?;
            let (history, append) = prepare(&main, &bytes, Some(rows))?;
            let append = append.unwrap();
            if i == 1 {
                let mut file = File::options().append(true).open(&main)?;
                file.write_all(&append.record[..append.record.len() - 1])?;
                // Lose both the staged writer and its JSONL transaction.
                continue;
            }
            append.commit(history, |_| Ok(()))?;
            assert_eq!(
                cold_main::read_blocking(&main, usize::MAX)?,
                compact_main::serialize_main(&session)?
            );
        }
        let mut raw = std::fs::read(&main)?;
        let view = split(&raw)?;
        assert_eq!(view.records, 2);
        assert_eq!(view.end, raw.len());
        let first_payload = view.base.len() + HEADER;
        raw[first_payload] ^= 1;
        std::fs::write(&main, &raw)?;
        let (bytes, rows) = history_log::encode_session(&mut session)?;
        assert!(prepare(&main, &bytes, Some(rows)).is_err());
        assert_eq!(std::fs::read(&main)?, raw);
        Ok(())
    }

    #[test]
    fn record_limit_falls_back_to_replacement_with_the_new_manifest() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let main = dir.path().join("session.json");
        let mut session = Session::new("full", "model");
        session
            .metadata
            .insert("stable".into(), "payload".repeat(500));
        session.add_message(Message::user("original"));
        durable_atomic_write_blocking(&main, &compact_main::serialize_main(&session)?, |_| Ok(()))?;
        // Build the fixture without doing a device sync per frame.
        let mut raw = std::fs::read(&main)?;
        for i in 0..MAX_RECORDS {
            session.metadata.insert("iteration".into(), i.to_string());
            let (_, frame) = prepare(&main, &compact_main::serialize_main(&session)?, None)?;
            raw.extend_from_slice(&frame.unwrap().record);
            std::fs::write(&main, &raw)?;
        }
        session.add_message(Message::assistant("final result", None));
        let expected = compact_main::serialize_main(&session)?;
        let (history, append) = prepare(&main, &expected, None)?;
        assert!(append.is_none());
        StagedReplacement::prepare(&main, &expected, Some(history))?.publish(|_| Ok(()))?;
        assert!(!std::fs::read(&main)?.contains(&0));
        assert_eq!(cold_main::read_blocking(&main, usize::MAX)?, expected);
        Ok(())
    }
}
