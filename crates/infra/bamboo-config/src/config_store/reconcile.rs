//! macOS can deliver FSEvents seconds late or miss an atomic replacement.
//! Check only the files consumed by the runtime, on the existing batching thread.
use super::{collect_event_paths, normalize_path};
use notify::Event;
use std::collections::BTreeSet;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const INTERVAL: Duration = Duration::from_millis(500);

#[derive(PartialEq, Eq)]
enum Version {
    Missing,
    Present {
        device: u64,
        inode: u64,
        len: u64,
        modified: (i64, i64),
        changed: (i64, i64),
    },
}

fn version(path: &Path) -> Option<Version> {
    match std::fs::symlink_metadata(path) {
        Ok(m) => Some(Version::Present {
            device: m.dev(),
            inode: m.ino(),
            len: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        }),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Some(Version::Missing),
        // Keep the previous sample on transient errors.
        Err(_) => None,
    }
}

pub(super) struct Reconciler {
    files: Vec<(PathBuf, Option<Version>)>,
    next: Instant,
}

impl Reconciler {
    pub(super) fn new(directory: &Path) -> Self {
        let root = normalize_path(directory.to_owned());
        let files = crate::SECTION_DESCRIPTORS
            .iter()
            .map(|section| section.file_name)
            .chain(super::LEGACY_CONFIG_FILES)
            .map(|name| {
                let path = root.join(name);
                let initial = version(&path);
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
        paths: &mut BTreeSet<PathBuf>,
    ) -> bool {
        loop {
            // Native traffic must not postpone the next check.
            if Instant::now() >= self.next {
                for (path, previous) in &self.files {
                    if version(path).is_some_and(|v| Some(&v) != previous.as_ref()) {
                        paths.insert(path.clone());
                    }
                }
                self.next = Instant::now() + INTERVAL;
                if !paths.is_empty() {
                    return true;
                }
            }
            match events.recv_timeout(self.next.saturating_duration_since(Instant::now())) {
                Ok(event) => {
                    collect_event_paths(event, paths);
                    return true;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return false,
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
            }
        }
    }

    // Sample again after debounce so a native callback and a recovered
    // replacement deliver one batch, even if the callback arrives much later.
    pub(super) fn finish(&mut self, paths: &mut BTreeSet<PathBuf>) {
        for (path, previous) in &mut self.files {
            if !paths.contains(path) {
                continue;
            }
            if let Some(current) = version(path) {
                if previous.as_ref() == Some(&current) {
                    paths.remove(path);
                } else {
                    *previous = Some(current);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn missed_change_takes_priority_over_a_late_callback_and_is_delivered_once() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("core.json");
        let backup = root.join("config.json.bak.2");
        std::fs::write(&path, b"old").unwrap();
        let mut recovery = Reconciler::new(&root);
        let (tx, rx) = mpsc::channel();
        let mut paths = BTreeSet::new();

        std::fs::write(&path, b"longer").unwrap();
        std::fs::write(&backup, b"backup").unwrap();
        std::fs::write(root.join("other.json"), b"unrelated").unwrap();
        tx.send(Ok(Event::default().add_path(path.clone())))
            .unwrap();
        drop(tx);

        recovery.next = Instant::now();
        assert!(recovery.wait(&rx, &mut paths));
        recovery.finish(&mut paths);
        assert_eq!(paths, BTreeSet::from([path.clone(), backup]));
        paths.clear();
        assert!(recovery.wait(&rx, &mut paths));
        assert_eq!(paths, BTreeSet::from([path]));
        recovery.finish(&mut paths);
        assert!(paths.is_empty());

        // An idle tick must neither publish again nor hold shutdown open.
        recovery.next = Instant::now();
        assert!(!recovery.wait(&rx, &mut paths));
        assert!(paths.is_empty());
    }
}
