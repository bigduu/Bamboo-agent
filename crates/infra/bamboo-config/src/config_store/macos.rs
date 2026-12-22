//! Reconcile the fixed configuration sources if macOS delays FSEvents.
//!
//! A metadata change is only a hint. The normal debounce, exact self-write
//! filter and section validators still decide what gets published.

use super::{collect_event_paths, normalize_path};
use notify::Event;
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const INTERVAL: Duration = Duration::from_millis(500);

#[derive(PartialEq, Eq)]
enum Stamp {
    Missing,
    File {
        identity: (u64, u64),
        length: u64,
        modified: (i64, i64),
        changed: (i64, i64),
    },
}

fn stamp(path: &Path) -> Option<Stamp> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_file() => Some(Stamp::File {
            identity: (m.dev(), m.ino()),
            length: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(Stamp::Missing),
        // Never open or follow a special file on the periodic path.
        _ => None,
    }
}

pub(super) struct Reconciliation {
    files: BTreeMap<PathBuf, Option<Stamp>>,
    next: Instant,
}

impl Reconciliation {
    pub(super) fn new(directory: &Path) -> Self {
        let directory = normalize_path(directory.to_owned());
        let files = crate::SECTION_DESCRIPTORS
            .iter()
            .map(|section| section.file_name)
            .chain(super::LEGACY_ROOT_FILES)
            .map(|name| {
                let path = directory.join(name);
                let initial = stamp(&path);
                (path, initial)
            })
            .collect();
        Self {
            files,
            next: Instant::now() + INTERVAL,
        }
    }

    pub(super) fn wait(
        &mut self,
        events: &mpsc::Receiver<notify::Result<Event>>,
    ) -> Option<BTreeSet<PathBuf>> {
        let mut paths = BTreeSet::new();
        loop {
            // Unrelated events must not restart the reconciliation deadline.
            if Instant::now() >= self.next {
                for (path, previous) in &self.files {
                    if let Some(current) = stamp(path) {
                        if previous.as_ref() != Some(&current) {
                            paths.insert(path.clone());
                        }
                    }
                }
                self.next = Instant::now() + INTERVAL;
                if !paths.is_empty() {
                    return Some(paths);
                }
            }
            match events.recv_timeout(self.next.saturating_duration_since(Instant::now())) {
                Ok(event) => {
                    collect_event_paths(event, &mut paths);
                    return Some(paths);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => return None,
            }
        }
    }

    // Sample only the batch being delivered. An edit elsewhere during
    // debounce must still be detected on the next reconciliation. Never
    // discard a native event based on metadata equality alone.
    pub(super) fn record(&mut self, paths: &BTreeSet<PathBuf>) {
        for path in paths {
            if let Some(previous) = self.files.get_mut(path) {
                *previous = stamp(path);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn busy_watcher_checks_only_due_changes_and_stops_on_disconnect() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let mcp = root.join("mcp.json");
        let core = root.join("core.json");
        let other = root.join("unrelated.json");
        let mut check = Reconciliation::new(&root);
        let (tx, rx) = mpsc::channel();
        std::fs::write(&mcp, b"{}").unwrap();
        let batch = BTreeSet::from([mcp]);

        // A different edit during debounce has no corresponding native event.
        std::fs::write(&core, b"{}").unwrap();
        check.record(&batch);
        tx.send(Ok(
            Event::new(notify::EventKind::Any).add_path(other.clone())
        ))
        .unwrap();
        check.next = Instant::now();
        let due = check.wait(&rx).unwrap();
        assert_eq!(due, BTreeSet::from([core]));
        check.record(&due);
        check.next = Instant::now();
        assert_eq!(check.wait(&rx).unwrap(), BTreeSet::from([other]));
        drop(tx);
        assert!(check.wait(&rx).is_none());
    }
}
