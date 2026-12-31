//! Anchored, link-free access to the canonical Inbox directory.
//!
//! The Inbox directory name and every name inside it are security-relevant:
//! when one of them is replaced by a symbolic link (or a Windows reparse
//! point), a path-based writer both mints a lock file outside the canonical
//! Session Inbox and publishes queue entries there. Names below the canonical
//! Inbox parent are therefore resolved relative to retained directory handles
//! only, with `O_NOFOLLOW` on Unix and `NtCreateFile`/`NtSetInformationFile`
//! with `FILE_OPEN_REPARSE_POINT` on Windows.
//!
//! Ancestors above that parent are deliberately still resolved through the
//! filesystem: platform roots such as macOS `/var` are symbolic links by design,
//! so a blanket no-follow walk from `/` would reject every real Inbox. The
//! parent is canonicalized once, and no name is resolved through a path string
//! again after that.

use bamboo_domain::io_error::invalid_input as invalid;
use bamboo_domain::io_error::optional_io;
use std::ffi::OsStr;
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Component, Components, Path, PathBuf};

/// A retained handle to the canonical Inbox directory.
pub(super) struct InboxAnchor {
    /// The Inbox address exactly as the caller names it. Relative paths built
    /// from that address are resolved against `dir`, never through the string.
    root: PathBuf,
    dir: File,
}

/// One mutation address inside the Inbox: intermediate names plus the leaf.
struct Parts<'a> {
    parents: Components<'a>,
    name: &'a OsStr,
}

/// Bounded repetitions of the create-then-open cycle for the lock name. It only
/// spans the interleaving between a creator and the callers that lost the race.
const LOCK_ATTEMPTS: usize = 8;

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
impl InboxAnchor {
    /// Retain the Inbox itself, creating it once if absent.
    pub(super) fn acquire(dir: &Path) -> std::io::Result<Self> {
        let leaf = dir
            .file_name()
            .ok_or_else(|| invalid("Inbox has no name"))?;
        // Unix rejects a NUL leaf before creating any of its ancestors.
        #[cfg(unix)]
        if leaf.as_encoded_bytes().contains(&0) {
            return Err(invalid("Inbox has no name"));
        }
        let parent = dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        // Ancestors may be links. Anchor the final name under the canonical parent.
        std::fs::create_dir_all(parent)?;
        let parent = platform::open_canonical_dir(parent)?;
        Ok(Self {
            root: dir.to_owned(),
            dir: Self::child_dir(&parent, leaf, true)?,
        })
    }

    /// Open the Inbox operation lock, creating it exactly once when absent, and
    /// require a regular file. A link (`ELOOP`), directory or device fails closed.
    ///
    /// Creation is separated from opening on purpose: a racing
    /// `openat(O_CREAT)` of a *new* name can spuriously fail with `ENOENT` on
    /// APFS, while a plain open of an existing name never does. The first writer
    /// therefore creates with `O_EXCL`, and every other caller only ever opens.
    pub(super) fn open_lock(&self, name: &str) -> std::io::Result<File> {
        let name = OsStr::new(name);
        let mut remaining = LOCK_ATTEMPTS;
        let file = loop {
            match platform::open_read_write(&self.dir, name, false) {
                Ok(file) => break file,
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            remaining -= 1;
            match platform::open_read_write(&self.dir, name, true) {
                Ok(file) => break file,
                Err(error)
                    if remaining > 0
                        && matches!(
                            error.kind(),
                            ErrorKind::AlreadyExists | ErrorKind::NotFound
                        ) =>
                {
                    continue
                }
                Err(error) => return Err(error),
            }
        };
        // Windows validates the object type on every relative open.
        #[cfg(unix)]
        if !file.metadata()?.is_file() {
            return Err(invalid("Inbox operation lock is not a regular file"));
        }
        Ok(file)
    }

    /// Split a path that must name an entry inside this Inbox. Absolute,
    /// `CurDir` and parent components are rejected, so an anchored operation can
    /// never be redirected out of the retained directory.
    fn parts<'a>(&self, path: &'a Path) -> std::io::Result<Parts<'a>> {
        let mut parents = path
            .strip_prefix(&self.root)
            .map_err(|_| invalid("Inbox path is outside its retained anchor"))?
            .components();
        // Check the whole address before performing any I/O, including mkdir.
        if parents
            .clone()
            .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(invalid("Inbox path has a non-literal component"));
        }
        let name = parents
            .next_back()
            .ok_or_else(|| invalid("Inbox path names the anchor itself"))?
            .as_os_str();
        Ok(Parts { parents, name })
    }

    fn child_dir(parent: &File, name: &OsStr, create: bool) -> std::io::Result<File> {
        match platform::open_dir(parent, name) {
            Err(error) if create && error.kind() == ErrorKind::NotFound => {
                // Re-open with the same no-follow checks after a racing creation.
                platform::create_dir(parent, name)?;
                platform::open_dir(parent, name)
            }
            result => result,
        }
    }

    /// Walk the intermediate names from the retained Inbox handle. A link or
    /// non-directory anywhere in the chain fails closed.
    fn parent_handle(&self, parents: Components<'_>, create: bool) -> std::io::Result<File> {
        let mut current = platform::duplicate(&self.dir)?;
        for parent in parents {
            current = Self::child_dir(&current, parent.as_os_str(), create)?;
        }
        Ok(current)
    }

    pub(super) fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
        let parts = self.parts(path)?;
        let parent = self.parent_handle(parts.parents, true)?;
        platform::create_dir(&parent, parts.name)?;
        // Re-open so an existing non-directory at that name is rejected instead
        // of being reported as a successful create.
        platform::open_dir(&parent, parts.name)?;
        Ok(())
    }

    /// Create a new entry that must not already exist. Callers use this for the
    /// hidden Maildir temp, so a pre-existing name is never truncated.
    pub(super) fn create_exclusive(&self, path: &Path) -> std::io::Result<File> {
        let parts = self.parts(path)?;
        let parent = self.parent_handle(parts.parents, false)?;
        platform::create_exclusive(&parent, parts.name)
    }

    /// Atomically replace the destination, matching the previous
    /// `rename`/`MoveFileEx` replacement contract.
    pub(super) fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        let from = self.parts(from)?;
        let to = self.parts(to)?;
        let from_dir = self.parent_handle(from.parents, false)?;
        let to_dir = self.parent_handle(to.parents, false)?;
        platform::rename(&from_dir, from.name, &to_dir, to.name)
    }

    pub(super) fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        let parts = self.parts(path)?;
        let parent = self.parent_handle(parts.parents, false)?;
        platform::remove(&parent, parts.name)
    }

    /// `symlink_metadata` equivalent: reports whether the name exists without
    /// following it.
    pub(super) fn entry_exists(&self, path: &Path) -> std::io::Result<bool> {
        let parts = self.parts(path)?;
        let parent = self.parent_handle(parts.parents, false)?;
        platform::exists(&parent, parts.name)
    }

    /// Legacy ACK reads already-persisted files independently of today's
    /// delivery limits. Keep the no-follow, regular-file check for those reads.
    pub(super) fn read_legacy_ack(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        use std::io::Read;

        let parts = self.parts(path)?;
        let parent = self.parent_handle(parts.parents, false)?;
        let mut file = platform::open_read_file(&parent, parts.name)?;
        let metadata = file.metadata()?;
        if metadata.is_dir() {
            return Err(std::io::ErrorKind::IsADirectory.into());
        }
        if !metadata.is_file() {
            return Err(invalid("Inbox anchor read target is not a regular file"));
        }
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    /// Read an existing regular file relative to the retained Inbox, without
    /// following a link at any component. Returns `None` when the name is absent.
    pub(super) fn read_existing(
        &self,
        path: &Path,
        limit: usize,
    ) -> std::io::Result<Option<Vec<u8>>> {
        let parts = self.parts(path)?;
        let parent = self.parent_handle(parts.parents, false)?;
        optional_io(Self::read_file(&parent, parts.name, limit))
    }

    fn read_file(parent: &File, name: &OsStr, limit: usize) -> std::io::Result<Vec<u8>> {
        use std::io::Read;
        let file = platform::open_read_file(parent, name)?;
        let metadata = file.metadata()?;
        #[cfg(unix)]
        if !metadata.is_file() {
            return Err(invalid("Inbox anchor read target is not a regular file"));
        }
        crate::invalid_data_if(
            metadata.len() > limit as u64,
            "Inbox anchor read target exceeds byte limit",
        )?;
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
        crate::invalid_data_if(
            bytes.len() > limit,
            "Inbox anchor read target exceeds byte limit",
        )?;
        Ok(bytes)
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod platform {
    use super::*;
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;

    fn c_name(value: &OsStr) -> std::io::Result<CString> {
        CString::new(value.as_bytes()).map_err(|_| invalid("invalid Inbox anchor name"))
    }

    /// Reopened from a canonical path, so `O_NOFOLLOW` only rejects a
    /// replacement between canonicalization and this open.
    pub(super) fn open_canonical_dir(path: &Path) -> std::io::Result<File> {
        let canonical = std::fs::canonicalize(path)?;
        bamboo_domain::unix_path::open_anchor(&c_name(canonical.as_os_str())?)
    }

    pub(super) fn create_dir(parent: &File, name: &OsStr) -> std::io::Result<()> {
        let name = c_name(name)?;
        let created =
            unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o755 as libc::mode_t) };
        if created == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        // A concurrent creator is re-validated by the caller's retried open.
        match error.kind() {
            ErrorKind::AlreadyExists => Ok(()),
            _ => Err(error),
        }
    }

    fn open_child(parent: &File, name: &OsStr, flags: libc::c_int) -> std::io::Result<File> {
        let name = c_name(name)?;
        // SAFETY: the parent remains open and the name is NUL-terminated. The
        // permission argument is supplied for all calls that can create a file.
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                flags | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                0o644 as libc::c_int,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    pub(super) fn duplicate(dir: &File) -> std::io::Result<File> {
        let fd = unsafe { libc::dup(dir.as_raw_fd()) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    pub(super) fn open_dir(parent: &File, name: &OsStr) -> std::io::Result<File> {
        open_child(parent, name, libc::O_RDONLY | libc::O_DIRECTORY)
    }

    pub(super) fn open_read_write(
        parent: &File,
        name: &OsStr,
        create: bool,
    ) -> std::io::Result<File> {
        let flags = if create {
            libc::O_CREAT | libc::O_EXCL
        } else {
            0
        };
        open_child(parent, name, libc::O_RDWR | flags)
    }

    pub(super) fn create_exclusive(parent: &File, name: &OsStr) -> std::io::Result<File> {
        open_child(parent, name, libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL)
    }

    pub(super) fn rename(
        from_dir: &File,
        from: &OsStr,
        to_dir: &File,
        to: &OsStr,
    ) -> std::io::Result<()> {
        let from = c_name(from)?;
        let to = c_name(to)?;
        let renamed = unsafe {
            libc::renameat(
                from_dir.as_raw_fd(),
                from.as_ptr(),
                to_dir.as_raw_fd(),
                to.as_ptr(),
            )
        };
        if renamed != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    pub(super) fn remove(parent: &File, name: &OsStr) -> std::io::Result<()> {
        let name = c_name(name)?;
        let removed = unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), 0) };
        if removed != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    pub(super) fn exists(parent: &File, name: &OsStr) -> std::io::Result<bool> {
        let name = c_name(name)?;
        let mut metadata = std::mem::MaybeUninit::<libc::stat>::zeroed();
        let found = unsafe {
            libc::fstatat(
                parent.as_raw_fd(),
                name.as_ptr(),
                metadata.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if found == 0 {
            return Ok(true);
        }
        let error = std::io::Error::last_os_error();
        match error.kind() {
            ErrorKind::NotFound => Ok(false),
            _ => Err(error),
        }
    }

    pub(super) fn open_read_file(parent: &File, name: &OsStr) -> std::io::Result<File> {
        open_child(parent, name, libc::O_RDONLY | libc::O_NONBLOCK)
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use bamboo_domain::windows_path::{
        check_disk_entry, literal_component, rename_relative, DiskEntryError, RelativeOpen,
        RelativeOpenError, RenameMode,
    };
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::{AsRawHandle, FromRawHandle};
    use windows_sys::Wdk::Storage::FileSystem::{
        FileDispositionInformation, NtSetInformationFile, FILE_CREATE, FILE_OPEN, FILE_OPEN_IF,
    };
    use windows_sys::Win32::Foundation::{
        INVALID_HANDLE_VALUE, OBJ_DONT_REPARSE, STATUS_OBJECT_NAME_COLLISION,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, DELETE, FILE_DISPOSITION_INFO, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES, FILE_READ_DATA,
        FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_DATA, OPEN_EXISTING,
        SYNCHRONIZE,
    };
    use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

    fn rejected(message: &str) -> std::io::Error {
        crate::invalid_data(message)
    }

    fn name_units(name: &OsStr) -> std::io::Result<Vec<u16>> {
        literal_component(name).ok_or_else(|| invalid("invalid Inbox anchor name"))
    }

    /// Absolute parent acquisition. The canonical path is opened with
    /// `FILE_FLAG_OPEN_REPARSE_POINT` and then validated, so a reparse point is
    /// observed as an object instead of being followed.
    pub(super) fn open_canonical_dir(path: &Path) -> std::io::Result<File> {
        let path =
            std::fs::canonicalize(path).map_err(|_| rejected("Inbox parent is not canonical"))?;
        let wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                std::ptr::null_mut(),
            )
        };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return Err(std::io::Error::last_os_error());
        }
        let file = unsafe { File::from_raw_handle(handle.cast()) };
        validate(&file, true)?;
        Ok(file)
    }

    fn open_relative(
        parent: &File,
        name: &OsStr,
        directory: bool,
        disposition: u32,
        access: u32,
    ) -> std::io::Result<File> {
        let file = RelativeOpen {
            access,
            disposition,
            sharing: FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            object_flags: OBJ_DONT_REPARSE,
            file_attributes: 0,
            backup_intent: true,
        }
        .open(parent, name_units(name)?, directory)
        .map_err(|err| match err {
            RelativeOpenError::InvalidName => invalid("invalid Inbox anchor name"),
            RelativeOpenError::InvalidHandle => rejected("Inbox anchor handle was rejected"),
            RelativeOpenError::Status(STATUS_OBJECT_NAME_COLLISION) => {
                bamboo_domain::io_error::already_exists("Inbox anchor name already exists")
            }
            err if err.is_missing() => {
                bamboo_domain::io_error::not_found("Inbox anchor name is absent")
            }
            _ => rejected("Inbox anchor name was rejected"),
        })?;
        validate(&file, directory)?;
        Ok(file)
    }

    fn validate(file: &File, directory: bool) -> std::io::Result<()> {
        check_disk_entry(file, directory).map_err(|err| match err {
            DiskEntryError::NotDisk => rejected("Inbox anchor object is not a disk object"),
            DiskEntryError::NotPlain => {
                rejected("Inbox anchor object is a reparse point or wrong type")
            }
            DiskEntryError::Query(err) => err,
        })
    }

    /// `canonicalize` returns a `\\?\`-verbatim path, which `CreateFileW`
    /// accepts and which no longer contains a traversable reparse point.
    pub(super) fn duplicate(dir: &File) -> std::io::Result<File> {
        dir.try_clone()
    }

    pub(super) fn open_dir(parent: &File, name: &OsStr) -> std::io::Result<File> {
        open_relative(
            parent,
            name,
            true,
            FILE_OPEN,
            FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        )
    }

    pub(super) fn create_dir(parent: &File, name: &OsStr) -> std::io::Result<()> {
        // `FILE_OPEN_IF` is the mkdir-with-existing-tolerant step; `validate`
        // inside the open still rejects a reparse point or a plain file.
        open_relative(
            parent,
            name,
            true,
            FILE_OPEN_IF,
            FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        )?;
        Ok(())
    }

    /// Open an existing regular file only, failing closed when it is absent.
    pub(super) fn open_read_write(
        parent: &File,
        name: &OsStr,
        create: bool,
    ) -> std::io::Result<File> {
        open_relative(
            parent,
            name,
            false,
            if create { FILE_CREATE } else { FILE_OPEN },
            FILE_READ_DATA | FILE_WRITE_DATA | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        )
    }

    pub(super) fn create_exclusive(parent: &File, name: &OsStr) -> std::io::Result<File> {
        open_read_write(parent, name, true)
    }

    pub(super) fn rename(
        from_dir: &File,
        from: &OsStr,
        to_dir: &File,
        to: &OsStr,
    ) -> std::io::Result<()> {
        // The rename target is the file itself, opened for its DELETE access so
        // the directory entry can be replaced; FILE_READ_ATTRIBUTES backs the
        // validation query every relative open performs.
        let file = open_relative(
            from_dir,
            from,
            false,
            FILE_OPEN,
            DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
        )?;
        rename_relative(&file, to_dir, &name_units(to)?, RenameMode::Replace)
            .map_err(|_| rejected("Inbox anchored mutation was rejected"))
    }

    pub(super) fn remove(parent: &File, name: &OsStr) -> std::io::Result<()> {
        let file = open_relative(
            parent,
            name,
            false,
            FILE_OPEN,
            DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
        )?;
        // Deletion is bound to the retained handle and completes when it closes.
        let info = FILE_DISPOSITION_INFO { DeleteFile: 1 };
        let mut status_block = IO_STATUS_BLOCK::default();
        // SAFETY: file and its fixed-size disposition request outlive the call.
        let status = unsafe {
            NtSetInformationFile(
                file.as_raw_handle(),
                &mut status_block,
                (&info as *const FILE_DISPOSITION_INFO).cast(),
                std::mem::size_of::<FILE_DISPOSITION_INFO>() as u32,
                FileDispositionInformation,
            )
        };
        if status < 0 {
            return Err(rejected("Inbox anchored mutation was rejected"));
        }
        Ok(())
    }

    pub(super) fn exists(parent: &File, name: &OsStr) -> std::io::Result<bool> {
        Ok(optional_io(open_relative(
            parent,
            name,
            false,
            FILE_OPEN,
            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        ))?
        .is_some())
    }

    /// The relative open validates the object is a non-reparse disk file.
    pub(super) fn open_read_file(parent: &File, name: &OsStr) -> std::io::Result<File> {
        open_relative(
            parent,
            name,
            false,
            FILE_OPEN,
            FILE_READ_DATA | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        )
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
impl InboxAnchor {
    pub(super) fn acquire(_: &Path) -> std::io::Result<Self> {
        Err(unsupported())
    }

    pub(super) fn open_lock(&self, _: &str) -> std::io::Result<File> {
        Err(unsupported())
    }

    pub(super) fn create_dir_all(&self, _: &Path) -> std::io::Result<()> {
        Err(unsupported())
    }

    pub(super) fn create_exclusive(&self, _: &Path) -> std::io::Result<File> {
        Err(unsupported())
    }

    pub(super) fn rename(&self, _: &Path, _: &Path) -> std::io::Result<()> {
        Err(unsupported())
    }

    pub(super) fn remove_file(&self, _: &Path) -> std::io::Result<()> {
        Err(unsupported())
    }

    pub(super) fn entry_exists(&self, _: &Path) -> std::io::Result<bool> {
        Err(unsupported())
    }

    pub(super) fn read_legacy_ack(&self, _: &Path) -> std::io::Result<Vec<u8>> {
        Err(unsupported())
    }

    pub(super) fn read_existing(&self, _: &Path, _: usize) -> std::io::Result<Option<Vec<u8>>> {
        Err(unsupported())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn unsupported() -> std::io::Error {
    bamboo_domain::io_error::unsupported("Inbox anchoring requires retained no-follow directories")
}
