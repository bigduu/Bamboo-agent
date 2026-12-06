//! Durable JSONL journal for the account change feed.
//!
//! Each [`ChangeEvent`] is appended as one JSON line to a rotating set of files
//! under `<bamboo_dir>/events/`, named `events-<20-digit-start-seq>.jsonl`. The
//! zero-padded start-seq in the filename makes the lexical file order match the
//! numeric seq order, so seeking and finding the oldest/newest file are cheap.
//!
//! ## Ownership model
//!
//! Each sink owns one writer task and never shares an [`EventJournal`] value.
//! Rolling processes serialize reopen/sequence/append through the fixed file
//! claim in [`super::account_sink`]. Reads ([`read_since`], [`oldest_seq`]) are
//! stateless free functions that open files read-only.
//!
//! ## Rotation & recovery
//!
//! A new file is opened lazily on the first append, named by that event's seq.
//! When the current file passes [`ROTATE_THRESHOLD_BYTES`] it is closed and the
//! next append opens a fresh file. A cross-process claimed append reopens the
//! newest underfilled file and truncates any partial crash tail first. On boot,
//! [`EventJournal::open`] recovers the max seq from the last complete event near
//! the tail rather than scanning an entire file.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::change_feed::ChangeEvent;

/// The account writer keeps Child completion identity in the existing journal
/// row. Public replay projects only the unchanged `ChangeEvent`.
#[derive(Serialize, Deserialize)]
pub(super) struct AccountJournalEntry {
    #[serde(flatten)]
    pub change: ChangeEvent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_completion_id: Option<String>,
}

/// Roll to a new journal file once the current one passes this size.
pub const ROTATE_THRESHOLD_BYTES: u64 = 8 * 1024 * 1024;

const FILE_PREFIX: &str = "events-";
const FILE_SUFFIX: &str = ".jsonl";
const SEQ_PAD_WIDTH: usize = 20;
const CURSOR_TAIL_BYTES: u64 = 8 * 1024;

fn file_name_for(start_seq: u64) -> String {
    format!("{FILE_PREFIX}{start_seq:0SEQ_PAD_WIDTH$}{FILE_SUFFIX}")
}

/// Parse the start-seq encoded in a journal filename, if it matches the scheme.
fn start_seq_from_name(name: &str) -> Option<u64> {
    name.strip_prefix(FILE_PREFIX)?
        .strip_suffix(FILE_SUFFIX)?
        .parse::<u64>()
        .ok()
}

/// List journal files in ascending seq order (by encoded start-seq).
fn list_journal_files(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut files: Vec<(u64, PathBuf)> = Vec::new();
    let read_dir = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(files),
        Err(e) => return Err(e),
    };
    for entry in read_dir {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(start) = start_seq_from_name(&name) {
            files.push((start, entry.path()));
        }
    }
    files.sort_by_key(|(start, _)| *start);
    Ok(files)
}

/// The greatest `seq` present across all journal files, or 0 if empty.
///
/// Reads only tail windows of the last file to find the last complete valid
/// line, tolerating a torn trailing line from a crash mid-write.
fn recover_max_seq(dir: &Path) -> io::Result<u64> {
    let files = list_journal_files(dir)?;
    let Some((_, path)) = files.last() else {
        return Ok(0);
    };
    recover_last_complete_event_seq(path)
}

/// Find the byte boundary after the last complete JSONL record.
pub(crate) fn last_complete_line_end(file: &mut File, len: u64) -> io::Result<u64> {
    const TAIL_CHUNK: usize = 8 * 1024;

    if len == 0 {
        return Ok(0);
    }
    file.seek(SeekFrom::Start(len - 1))?;
    let mut last = [0u8; 1];
    file.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(len);
    }

    let mut cursor = len;
    let mut buffer = vec![0u8; TAIL_CHUNK];
    while cursor > 0 {
        let read_len = usize::try_from(cursor.min(TAIL_CHUNK as u64)).unwrap_or(TAIL_CHUNK);
        cursor -= read_len as u64;
        file.seek(SeekFrom::Start(cursor))?;
        file.read_exact(&mut buffer[..read_len])?;
        if let Some(position) = buffer[..read_len].iter().rposition(|byte| *byte == b'\n') {
            return Ok(cursor + position as u64 + 1);
        }
    }
    Ok(0)
}

fn recover_last_complete_event_seq(path: &Path) -> io::Result<u64> {
    const INITIAL_TAIL_WINDOW: u64 = 8 * 1024;

    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    let complete_end = last_complete_line_end(&mut file, len)?;
    if complete_end == 0 {
        return Ok(0);
    }
    let mut window = INITIAL_TAIL_WINDOW.min(complete_end);
    loop {
        let start = complete_end - window;
        file.seek(SeekFrom::Start(start))?;
        let mut bytes = vec![0u8; window as usize];
        file.read_exact(&mut bytes)?;
        let lines = bytes.split(|byte| *byte == b'\n').collect::<Vec<_>>();
        for (index, line) in lines.iter().enumerate().rev() {
            // A non-zero window start may bisect a JSON line.
            if start > 0 && index == 0 {
                continue;
            }
            let line = *line;
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if line.is_empty() {
                continue;
            }
            if let Ok(event) = serde_json::from_slice::<ChangeEvent>(line) {
                return Ok(event.seq);
            }
        }
        if start == 0 {
            return Ok(0);
        }
        window = window.saturating_mul(2).min(complete_end);
    }
}

/// Append-only writer for the change-feed journal.
pub struct EventJournal {
    dir: PathBuf,
    current: Option<BufWriter<File>>,
    bytes_written: u64,
    rotate_threshold: u64,
}

impl EventJournal {
    /// Open (or create) the journal directory and recover the max seq seen.
    ///
    /// Returns the writer plus the recovered max seq (0 for a fresh journal),
    /// which the caller uses to seed the sequence counter.
    pub fn open(dir: PathBuf) -> io::Result<(Self, u64)> {
        Self::open_with_threshold(dir, ROTATE_THRESHOLD_BYTES)
    }

    /// Like [`Self::open`] but with a custom rotation threshold (bytes). A small
    /// threshold forces one file per event, which retention/resume tests use to
    /// build a multi-file journal deterministically.
    pub fn open_with_threshold(dir: PathBuf, rotate_threshold: u64) -> io::Result<(Self, u64)> {
        std::fs::create_dir_all(&dir)?;
        let max_seq = recover_max_seq(&dir)?;
        Ok((
            Self {
                dir,
                current: None,
                bytes_written: 0,
                rotate_threshold,
            },
            max_seq,
        ))
    }

    /// Open under the account-wide journal claim and resume the newest file
    /// when it is below the rotation threshold. A partial crash tail is
    /// truncated to the last complete newline before append, so reopening does
    /// not concatenate a valid event onto an invalid JSON fragment.
    pub(crate) fn open_for_locked_append(dir: PathBuf) -> io::Result<(Self, u64)> {
        std::fs::create_dir_all(&dir)?;
        let files = list_journal_files(&dir)?;
        let mut current = None;
        let mut bytes_written = 0;
        if let Some((_, path)) = files.last() {
            let mut reader = File::open(path)?;
            let file_len = reader.metadata()?.len();
            let complete_len = last_complete_line_end(&mut reader, file_len)?;
            drop(reader);
            if complete_len != file_len {
                let file = OpenOptions::new().write(true).open(path)?;
                file.set_len(complete_len)?;
                file.sync_data()?;
            }
            if complete_len == 0 {
                std::fs::remove_file(path)?;
                sync_directory(&dir)?;
                return Self::open_for_locked_append(dir);
            }
            if complete_len < ROTATE_THRESHOLD_BYTES {
                current = Some(BufWriter::new(OpenOptions::new().append(true).open(path)?));
                bytes_written = complete_len;
            }
        }
        let max_seq = recover_max_seq(&dir)?;
        Ok((
            Self {
                dir,
                current,
                bytes_written,
                rotate_threshold: ROTATE_THRESHOLD_BYTES,
            },
            max_seq,
        ))
    }

    /// Append one change event as a JSON line, rotating first if needed.
    ///
    /// The line is flushed immediately: change events are low-volume, and
    /// flushing keeps concurrent `/stream` replays able to read the latest
    /// line without waiting on a timer.
    pub fn append(&mut self, ce: &ChangeEvent) -> io::Result<()> {
        self.append_inner(ce.seq, ce, false)
    }

    /// Append, flush, and sync the journal file before returning. Confirmed
    /// cross-process publications use this while holding the global journal
    /// claim so acknowledgement means the dedupe truth is durable.
    pub(crate) fn append_synced(&mut self, ce: &ChangeEvent) -> io::Result<()> {
        self.append_inner(ce.seq, ce, true)
    }

    pub(super) fn append_account_entry_synced(
        &mut self,
        entry: &AccountJournalEntry,
    ) -> io::Result<()> {
        if entry.child_completion_id.is_some() {
            self.append_inner(entry.change.seq, entry, true)
        } else {
            self.append_synced(&entry.change)
        }
    }

    fn append_inner(&mut self, seq: u64, entry: &impl Serialize, sync: bool) -> io::Result<()> {
        let created_file = self.current.is_none();
        if created_file {
            let path = self.dir.join(file_name_for(seq));
            let file = OpenOptions::new().create(true).append(true).open(&path)?;
            self.current = Some(BufWriter::new(file));
            self.bytes_written = 0;
        }

        let mut line = serde_json::to_string(entry).map_err(io::Error::other)?;
        line.push('\n');

        let writer = self
            .current
            .as_mut()
            .expect("current writer set above when None");
        writer.write_all(line.as_bytes())?;
        writer.flush()?;
        if sync {
            writer.get_ref().sync_data()?;
            if created_file {
                sync_directory(&self.dir)?;
            }
        }
        self.bytes_written += line.len() as u64;

        if self.bytes_written >= self.rotate_threshold {
            // Drop the current writer; the next append opens a fresh file named
            // by that event's seq.
            self.current = None;
        }
        Ok(())
    }
}

fn sync_directory(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Read all change events with `seq > since`, in ascending seq order.
///
/// Scans the journal files whose range may contain matching events. Used by the
/// `/stream` resume path and by delta `/history?since`.
pub fn read_since(dir: &Path, since: u64) -> io::Result<Vec<ChangeEvent>> {
    read_since_rows(dir, since, |change: &ChangeEvent| change.seq)
}

pub(super) fn read_account_entries_since(
    dir: &Path,
    since: u64,
) -> io::Result<Vec<AccountJournalEntry>> {
    read_since_rows(dir, since, |entry: &AccountJournalEntry| entry.change.seq)
}

fn decode_rows<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> impl DoubleEndedIterator<Item = T> + '_ {
    bytes.split(|byte| *byte == b'\n').filter_map(|line| {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            return None;
        }
        serde_json::from_slice(line).ok()
    })
}

/// Try a bounded read near the end of a segment. On a miss, rewind for the
/// ordinary scan. The segment can be appended while a reader holds it open.
fn read_cursor_tail<T: serde::de::DeserializeOwned>(
    file: &mut File,
    since: u64,
    seq: &impl Fn(&T) -> u64,
) -> io::Result<Option<Vec<T>>> {
    let len = file.metadata()?.len();
    if len <= CURSOR_TAIL_BYTES {
        return Ok(None);
    }
    file.seek(SeekFrom::Start(len - CURSOR_TAIL_BYTES))?;
    let mut bytes = Vec::with_capacity(CURSOR_TAIL_BYTES as usize);
    (&mut *file)
        .take(CURSOR_TAIL_BYTES)
        .read_to_end(&mut bytes)?;

    // The seek may land inside a row. Once a complete row reaches the
    // cursor, the segment's increasing sequences rule out earlier matches.
    if let Some(end_of_first_line) = bytes.iter().position(|byte| *byte == b'\n') {
        let mut tail = Vec::new();
        for row in decode_rows::<T>(&bytes[end_of_first_line + 1..]).rev() {
            if seq(&row) <= since {
                tail.reverse();
                return Ok(Some(tail));
            }
            tail.push(row);
        }
    }
    file.rewind()?;
    Ok(None)
}

fn read_since_rows<T: serde::de::DeserializeOwned>(
    dir: &Path,
    since: u64,
    seq: impl Fn(&T) -> u64,
) -> io::Result<Vec<T>> {
    let files = list_journal_files(dir)?;
    let mut out = Vec::new();
    for (idx, (start, path)) in files.iter().enumerate() {
        // Skip a file only when the *next* file's start-seq proves this whole
        // file precedes `since` (i.e. every event here is <= since).
        if let Some((next_start, _)) = files.get(idx + 1) {
            if next_start.saturating_sub(1) <= since {
                continue;
            }
        }
        let mut file = File::open(path)?;
        if *start <= since {
            if let Some(tail) = read_cursor_tail(&mut file, since, &seq)? {
                out.extend(tail);
                continue;
            }
        }
        let mut contents = Vec::new();
        file.read_to_end(&mut contents)?;
        out.extend(decode_rows::<T>(&contents).filter(|entry| seq(entry) > since));
    }
    Ok(out)
}

/// The smallest `seq` still retained in the journal, or `None` if empty.
///
/// Derived from the lexically-smallest filename's encoded start-seq. Used to
/// decide whether a resuming client's cursor predates the retained window
/// (triggering a `feed_reset`).
pub fn oldest_seq(dir: &Path) -> io::Result<Option<u64>> {
    let files = list_journal_files(dir)?;
    Ok(files.first().map(|(start, _)| *start))
}

/// Delete the oldest journal files, keeping at most `max_files` newest.
///
/// Called at boot to bound disk usage. Change events are low-volume, so a
/// file-count cap (each file ~[`ROTATE_THRESHOLD_BYTES`]) is a predictable
/// proxy for a size budget. A client whose cursor falls below the new oldest
/// retained seq is told to full-resync via a `feed_reset` on `/stream`.
///
/// Returns the number of files deleted.
pub fn prune(dir: &Path, max_files: usize) -> io::Result<usize> {
    let files = list_journal_files(dir)?;
    if files.len() <= max_files {
        return Ok(0);
    }
    let to_delete = files.len() - max_files;
    let mut deleted = 0;
    for (_, path) in files.iter().take(to_delete) {
        match std::fs::remove_file(path) {
            Ok(()) => deleted += 1,
            Err(e) => tracing::warn!("failed to prune journal file {}: {e}", path.display()),
        }
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::AgentEvent;
    use chrono::Utc;

    fn ev(seq: u64) -> ChangeEvent {
        ChangeEvent {
            seq,
            ts: Utc::now(),
            session_id: Some(format!("s{seq}")),
            event: AgentEvent::SessionDeleted {
                session_id: format!("s{seq}"),
            },
        }
    }

    #[test]
    #[ignore = "release-mode benchmark for account feed cursor replay"]
    fn benchmark_account_feed_resume() {
        use std::time::Instant;

        fn measure(dir: &Path, total: u64, since: u64, workload: &str) {
            const SAMPLES: usize = 40;
            let mut samples = Vec::with_capacity(SAMPLES);
            for iteration in 0..=SAMPLES {
                let start = Instant::now();
                let events = read_since(dir, since).unwrap();
                let elapsed = start.elapsed();
                assert!(events.iter().map(|event| event.seq).eq(since + 1..=total));
                if iteration != 0 {
                    samples.push(elapsed);
                }
            }
            samples.sort_unstable();
            println!(
                "BENCH account-feed workload={workload} events={total} p50_us={} p95_us={}",
                samples[(SAMPLES - 1) / 2].as_micros(),
                samples[(SAMPLES * 95).div_ceil(100) - 1].as_micros(),
            );
        }

        for total in [1_000, 20_000, 50_000] {
            let dir = tempfile::tempdir().unwrap();
            let (mut journal, _) = EventJournal::open(dir.path().to_path_buf()).unwrap();
            for seq in 1..=total {
                journal.append(&ev(seq)).unwrap();
            }
            drop(journal);
            assert_eq!(list_journal_files(dir.path()).unwrap().len(), 1);
            measure(dir.path(), total, total - 8, "near-tail");
            measure(dir.path(), total, total, "caught-up");
            if total == 50_000 {
                measure(dir.path(), total, 1_000, "older-cursor");
            }
        }
    }

    #[test]
    fn round_trips_and_reads_since() {
        let dir = tempfile::tempdir().unwrap();
        let (mut j, max) = EventJournal::open(dir.path().to_path_buf()).unwrap();
        assert_eq!(max, 0);
        for seq in 1..=5 {
            j.append(&ev(seq)).unwrap();
        }
        let got = read_since(dir.path(), 0).unwrap();
        assert_eq!(
            got.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );

        let tail = read_since(dir.path(), 3).unwrap();
        assert_eq!(tail.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![4, 5]);

        let none = read_since(dir.path(), 5).unwrap();
        assert!(none.is_empty());
    }

    #[test]
    fn large_segment_resume_preserves_order_and_account_entry_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let (mut journal, _) = EventJournal::open(dir.path().to_path_buf()).unwrap();
        for seq in 1..=512 {
            journal.append(&ev(seq)).unwrap();
        }
        drop(journal);

        let path = dir.path().join(file_name_for(1));
        let mut file = OpenOptions::new().append(true).open(path).unwrap();
        assert!(file.metadata().unwrap().len() > CURSOR_TAIL_BYTES);
        file.write_all(b"invalid row\n").unwrap();
        let marked = AccountJournalEntry {
            change: ev(513),
            child_completion_id: Some("completed-child".into()),
        };
        serde_json::to_writer(&mut file, &marked).unwrap();
        file.write_all(b"\r\n{\"seq\":514,").unwrap();
        drop(file);

        let (mut journal, max) = EventJournal::open(dir.path().to_path_buf()).unwrap();
        assert_eq!(max, 513);
        journal.append(&ev(514)).unwrap();
        journal.append(&ev(515)).unwrap();
        drop(journal);

        let tail = read_since(dir.path(), 509).unwrap();
        assert!(tail.iter().map(|event| event.seq).eq(510..=515));
        let entries = read_account_entries_since(dir.path(), 512).unwrap();
        assert!(entries.iter().map(|entry| entry.change.seq).eq(513..=515));
        assert_eq!(
            entries[0].child_completion_id.as_deref(),
            Some("completed-child")
        );
        let older = read_since(dir.path(), 2).unwrap();
        assert!(older.iter().map(|event| event.seq).eq(3..=515));
    }

    #[test]
    fn tail_resume_falls_back_for_a_row_larger_than_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let (mut journal, _) = EventJournal::open(dir.path().to_path_buf()).unwrap();
        journal.append(&ev(1)).unwrap();
        let id = "x".repeat(CURSOR_TAIL_BYTES as usize);
        let mut event = ev(2);
        event.event = AgentEvent::SessionDeleted {
            session_id: id.clone(),
        };
        event.session_id = Some(id.clone());
        journal.append(&event).unwrap();
        drop(journal);

        let tail = read_since(dir.path(), 1).unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].seq, 2);
        assert_eq!(tail[0].session_id.as_deref(), Some(id.as_str()));
    }

    #[test]
    fn recovers_max_seq_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (mut j, _) = EventJournal::open(dir.path().to_path_buf()).unwrap();
            for seq in 1..=3 {
                j.append(&ev(seq)).unwrap();
            }
        }
        let (_j, max) = EventJournal::open(dir.path().to_path_buf()).unwrap();
        assert_eq!(max, 3);
    }

    #[test]
    fn rotates_by_size_and_reads_across_files() {
        let dir = tempfile::tempdir().unwrap();
        // Tiny threshold so each append rotates.
        let (mut j, _) = EventJournal::open_with_threshold(dir.path().to_path_buf(), 1).unwrap();
        for seq in 1..=4 {
            j.append(&ev(seq)).unwrap();
        }
        let files = list_journal_files(dir.path()).unwrap();
        assert!(files.len() >= 2, "expected rotation into multiple files");
        let got = read_since(dir.path(), 0).unwrap();
        assert_eq!(
            got.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(oldest_seq(dir.path()).unwrap(), Some(1));
    }

    #[test]
    fn prune_keeps_newest_files_and_advances_oldest() {
        let dir = tempfile::tempdir().unwrap();
        // One file per event.
        let (mut j, _) = EventJournal::open_with_threshold(dir.path().to_path_buf(), 1).unwrap();
        for seq in 1..=6 {
            j.append(&ev(seq)).unwrap();
        }
        assert_eq!(list_journal_files(dir.path()).unwrap().len(), 6);

        let deleted = prune(dir.path(), 2).unwrap();
        assert_eq!(deleted, 4);
        // Only the two newest files (seq 5, 6) remain.
        assert_eq!(oldest_seq(dir.path()).unwrap(), Some(5));
        let remaining = read_since(dir.path(), 0).unwrap();
        assert_eq!(
            remaining.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![5, 6]
        );

        // Pruning below the file count is a no-op.
        assert_eq!(prune(dir.path(), 10).unwrap(), 0);
    }

    #[test]
    fn tolerates_torn_final_line_on_recovery() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (mut j, _) = EventJournal::open(dir.path().to_path_buf()).unwrap();
            for seq in 1..=3 {
                j.append(&ev(seq)).unwrap();
            }
        }
        // Append a partial (torn) line directly to the newest file.
        let files = list_journal_files(dir.path()).unwrap();
        let (_, path) = files.last().unwrap();
        let mut f = OpenOptions::new().append(true).open(path).unwrap();
        f.write_all(b"{\"seq\":4,\"ts\":\"broke").unwrap();
        drop(f);

        let (_j, max) = EventJournal::open(dir.path().to_path_buf()).unwrap();
        assert_eq!(max, 3, "torn line must be ignored");
    }
}
