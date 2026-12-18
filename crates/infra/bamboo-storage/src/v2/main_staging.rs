//! Incremental physical writes, with a complete, independently readable Main.
//! Only the private staging file is modified. A clone is never evidence of
//! validity: compare its own bytes with the final, reconciled serialization.

use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

// Cloning and comparing small files can cost more than a sequential write.
// Keep both small sessions and transitions from a small Main on the old path.
#[cfg(any(target_os = "macos", target_os = "linux"))]
const MIN_CLONE_BYTES: usize = 4 * 1024 * 1024;

pub(super) fn stage(path: &Path, tmp: &Path, bytes: &[u8]) -> io::Result<File> {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    if bytes.len() >= MIN_CLONE_BYTES && path.file_name().is_some_and(|name| name == "session.json")
    {
        if let Some((file, _)) = cow::try_stage(path, tmp, bytes)? {
            return Ok(file);
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let _ = path;
    let mut file = File::options().create_new(true).write(true).open(tmp)?;
    file.write_all(bytes)?;
    Ok(file)
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
mod cow {
    use super::*;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{FileExt, OpenOptionsExt};

    #[cfg(target_os = "macos")]
    fn clone_to(source: &File, tmp: &Path) -> io::Result<Option<File>> {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        // Do not carry executable, special, read-only or publicly writable
        // modes into the replacement. The ordinary path creates a fresh file.
        let mode = source.metadata()?.permissions().mode() & 0o7777;
        if mode & !0o644 != 0 || mode & 0o600 != 0o600 {
            return Ok(None);
        }
        let name = std::ffi::CString::new(tmp.as_os_str().as_bytes())?;
        const CLONE_NOOWNERCOPY: u32 = 0x0002;
        // SAFETY: source and the nul-terminated destination outlive the call.
        // fclonefileat creates a new entry and never overwrites an existing one.
        let result = unsafe {
            libc::fclonefileat(
                source.as_raw_fd(),
                libc::AT_FDCWD,
                name.as_ptr(),
                CLONE_NOOWNERCOPY,
            )
        };
        if result != 0 {
            return Ok(None);
        }
        File::options()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(tmp)
            .map(Some)
    }

    #[cfg(target_os = "linux")]
    fn clone_to(source: &File, tmp: &Path) -> io::Result<Option<File>> {
        let file = File::create_new(tmp)?;
        // SAFETY: both descriptors remain open. FICLONE takes the source fd by value.
        if unsafe { libc::ioctl(file.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) } != 0 {
            drop(file);
            std::fs::remove_file(tmp)?;
            return Ok(None);
        }
        Ok(Some(file))
    }

    pub(super) fn try_stage(
        path: &Path,
        tmp: &Path,
        bytes: &[u8],
    ) -> io::Result<Option<(File, usize)>> {
        let Ok(source) = File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        else {
            return Ok(None);
        };
        let meta = source.metadata()?;
        if !meta.is_file() || meta.len() < MIN_CLONE_BYTES as u64 {
            return Ok(None);
        }
        let Some(file) = clone_to(&source, tmp)? else {
            return Ok(None);
        };
        let written = patch(&file, bytes)?;
        tracing::trace!(target: "bamboo.session_persistence", written, serialized_bytes = bytes.len(), "staged Main on a copy-on-write filesystem");
        Ok(Some((file, written)))
    }

    // Read from the clone, never the live path or a cached prior generation.
    // Coalesce adjacent changed blocks, including an entirely shifted suffix.
    pub(super) fn patch(file: &File, bytes: &[u8]) -> io::Result<usize> {
        const BLOCK: usize = 16 * 1024;
        let old_len = file.metadata()?.len();
        let common = old_len.min(bytes.len() as u64) as usize;
        let mut buf = vec![0; BLOCK * 16];
        let mut offset = 0;
        let mut dirty = None;
        let mut written = 0;
        while offset < common {
            let len = buf.len().min(common - offset);
            file.read_exact_at(&mut buf[..len], offset as u64)?;
            for block in buf[..len].chunks(BLOCK) {
                if block != &bytes[offset..offset + block.len()] {
                    dirty.get_or_insert(offset);
                } else if let Some(start) = dirty.take() {
                    file.write_all_at(&bytes[start..offset], start as u64)?;
                    written += offset - start;
                }
                offset += block.len();
            }
        }
        let start = dirty.unwrap_or(common);
        file.write_all_at(&bytes[start..], start as u64)?;
        if old_len > bytes.len() as u64 {
            file.set_len(bytes.len() as u64)?;
        }
        Ok(written + bytes.len() - start)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v2::{compact_main, durable_atomic_write_blocking, DurableWritePhase};
    use bamboo_domain::{Message, Session};

    #[test]
    fn large_root_publication_preserves_the_old_main_until_replace() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("session.json");
        let mut session = Session::new("large-root", "model");
        session.add_message(Message::user("a".repeat(5 * 1024 * 1024)));
        let old = compact_main::serialize_main(&session)?;
        std::fs::write(&path, &old)?;
        session.add_message(Message::assistant("one more message", None));
        let next = compact_main::serialize_main(&session)?;
        let rejected = durable_atomic_write_blocking(&path, &next, |phase| {
            if matches!(phase, DurableWritePhase::BeforeReplace) {
                assert_eq!(std::fs::read(&path)?, old);
                return Err(io::Error::other("reject publication"));
            }
            Ok(())
        });
        assert_eq!(rejected.unwrap_err().to_string(), "reject publication");
        assert_eq!(std::fs::read_dir(home.path())?.count(), 1);
        assert_eq!(std::fs::read(&path)?, old);
        durable_atomic_write_blocking(&path, &next, |_| Ok(()))?;
        assert_eq!(std::fs::read(&path)?, next);
        let saved = crate::v2::control_main::full_session(&std::fs::read(&path)?)?;
        assert_eq!(saved.messages.len(), 2);
        assert_eq!(saved.messages[1].content, "one more message");
        Ok(())
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn small_main_growing_past_threshold_uses_plain_replacement() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("session.json");
        let tmp = home.path().join("staging");
        std::fs::write(&path, b"short")?;
        let bytes = vec![42; MIN_CLONE_BYTES];
        assert!(cow::try_stage(&path, &tmp, &bytes)?.is_none());
        stage(&path, &tmp, &bytes)?.sync_all()?;
        assert_eq!(std::fs::read(&tmp)?, bytes);
        assert_eq!(std::fs::read(&path)?, b"short");
        Ok(())
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn changed_ranges_cover_sparse_edits_growth_shifts_and_truncation() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let tmp = home.path().join("staging");
        let file = File::create_new(&tmp)?;
        let mut bytes = vec![0; 1024 * 1024 + 5];
        assert_eq!(cow::patch(&file, &bytes)?, bytes.len());
        assert_eq!(cow::patch(&file, &bytes)?, 0);
        for index in [0, 256 * 1024 - 1, 256 * 1024, 1024 * 1024] {
            bytes[index] = 1;
        }
        bytes.extend_from_slice(b"tail");
        assert_eq!(cow::patch(&file, &bytes)?, 3 * 16384 + 9);
        assert_eq!(std::fs::read(&tmp)?, bytes);
        bytes.drain(0..11);
        cow::patch(&file, &bytes)?;
        assert_eq!(std::fs::read(&tmp)?, bytes);
        cow::patch(&file, &[])?;
        assert_eq!(file.metadata()?.len(), 0);
        Ok(())
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    #[ignore = "requires a local clone-capable filesystem"]
    fn large_root_append_staged_bytes() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("session.json");
        let tmp = home.path().join("staging");
        let mut session = Session::new("large-root", "model");
        session.add_message(Message::user("a".repeat(35 * 1024 * 1024)));
        let old = compact_main::serialize_main(&session)?;
        std::fs::write(&path, &old)?;
        session.add_message(Message::assistant("one more message", None));
        let next = compact_main::serialize_main(&session)?;
        let (file, written) = cow::try_stage(&path, &tmp, &next)?.expect("requires file cloning");
        file.sync_all()?;
        println!("Root append serialized={} written={written}", next.len());
        assert!(written < 64 * 1024);
        assert_eq!(std::fs::read(&tmp)?, next);
        assert_eq!(std::fs::read(&path)?, old);
        Ok(())
    }
}
