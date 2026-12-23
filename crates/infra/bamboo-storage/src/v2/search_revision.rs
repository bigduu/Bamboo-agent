//! A search revision is an opaque equality token. Under the Session writer
//! lock, extend it with one fresh UUID. Readers (including older processes)
//! compare the entire token. A partial suffix matches neither queued version.
//! Rotate by ordinary atomic replacement on malformed input or at the bound.

use std::{
    fs::{self, File},
    io::{self, Read, Write},
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::Path,
};
use uuid::Uuid;

const WIDTH: usize = 36;
const MAX_BYTES: usize = (WIDTH + 1) * 32 - 1;

pub(super) struct Append {
    file: File,
    pub(super) expected: String,
}

fn valid(token: &str) -> bool {
    token.len() == WIDTH && Uuid::parse_str(token).is_ok()
}

impl Append {
    pub(super) fn prepare(path: &Path, bytes: &[u8]) -> Option<Self> {
        let fresh = std::str::from_utf8(bytes).ok()?;
        if !valid(fresh) {
            return None;
        }
        let mut file = File::options()
            .read(true)
            .append(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .ok()?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() || meta.nlink() != 1 || meta.len() >= MAX_BYTES as u64 {
            return None;
        }
        let mut expected = String::new();
        (&mut file)
            .take(MAX_BYTES as u64)
            .read_to_string(&mut expected)
            .ok()?;
        if expected.len() != meta.len() as usize || !expected.split('!').all(valid) {
            return None;
        }
        expected.push('!');
        expected.push_str(fresh);
        Some(Self { file, expected })
    }

    pub(super) fn commit(&mut self, path: &Path) -> io::Result<()> {
        let meta = fs::symlink_metadata(path)?;
        let opened = self.file.metadata()?;
        let old_len = self.expected.len() - WIDTH - 1;
        let mut current = [0; MAX_BYTES];
        if !meta.is_file()
            || meta.nlink() != 1
            || meta.len() != old_len as u64
            || meta.dev() != opened.dev()
            || meta.ino() != opened.ino()
            || self.file.read_at(&mut current, 0)? != old_len
            || current[..old_len] != self.expected.as_bytes()[..old_len]
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "search revision changed during save",
            ));
        }
        // Only this guarded writer can update the marker. Never retry a
        // short append. The next save will replace the incomplete marker.
        if self.file.write(&self.expected.as_bytes()[old_len..])? != WIDTH + 1 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "short search revision append",
            ));
        }
        tracing::debug!(target: "bamboo.session_persistence", phase = "search_revision_append",
            bytes = self.expected.len(), "Extended derived search revision");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v2::{
        DurableWritePhase, Replacement, StagedReplacement, SEARCH_INDEX_REVISION_FILE,
    };

    fn staged(path: &Path) -> StagedReplacement {
        let fresh = Uuid::new_v4().to_string();
        StagedReplacement {
            path: path.into(),
            action: Replacement::Revision(Append::prepare(path, fresh.as_bytes()).unwrap()),
            history: None,
        }
    }

    #[test]
    fn revision_staging_is_inert_and_rejects_lost_authority_or_file_changes() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join(SEARCH_INDEX_REVISION_FILE);
        let initial = Uuid::new_v4().to_string();
        fs::write(&path, &initial)?;
        drop(staged(&path));
        let denied = staged(&path).publish(|phase| {
            if phase == DurableWritePhase::BeforeReplace {
                return Err(io::Error::other("lost owner"));
            }
            Ok(())
        });
        assert!(denied.is_err());
        assert_eq!(fs::read_to_string(&path)?, initial);
        let stale = staged(&path);
        let new = Uuid::new_v4().to_string();
        fs::write(&path, &new)?;
        assert!(stale.publish(|_| Ok(())).is_err());
        let replaced = staged(&path);
        let other = root.path().join("other");
        fs::rename(&path, &other)?;
        fs::write(&path, &new)?;
        assert!(replaced.publish(|_| Ok(())).is_err());
        assert_eq!(fs::read_to_string(&path)?, new);
        assert_eq!(fs::read_to_string(&other)?, new);
        Ok(())
    }

    #[test]
    fn revision_bounds_and_torn_suffix_force_rotation() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join(SEARCH_INDEX_REVISION_FILE);
        let fresh = || Uuid::new_v4().to_string();
        let prepare = || Append::prepare(&path, fresh().as_bytes());
        assert!(prepare().is_none());
        let mut expected = fresh();
        fs::write(&path, &expected)?;
        for _ in 1..32 {
            let mut pending = prepare().unwrap();
            assert!(pending.expected.starts_with(&expected));
            pending.commit(&path)?;
            expected = pending.expected;
            assert_eq!(fs::read_to_string(&path)?, expected);
        }
        assert_eq!(expected.len(), MAX_BYTES);
        assert!(prepare().is_none());
        let old = fresh();
        let next = format!("{old}!{}", fresh());
        for n in old.len() + 1..next.len() {
            fs::write(&path, &next[..n])?;
            assert!(prepare().is_none());
        }
        let other = root.path().join("other");
        fs::write(&path, &old)?;
        fs::hard_link(&path, &other)?;
        assert!(prepare().is_none());
        fs::remove_file(&path)?;
        std::os::unix::fs::symlink(&other, &path)?;
        assert!(prepare().is_none());
        let new = fresh();
        StagedReplacement::prepare(&path, new.as_bytes(), None)?.publish(|_| Ok(()))?;
        assert_eq!(fs::read_to_string(&path)?, new);
        assert_eq!(fs::read_to_string(&other)?, old);
        Ok(())
    }
}
