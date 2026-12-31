//! Read-only descriptor operations for retained directory and file proofs.
use std::ffi::{CStr, CString, OsStr};
use std::fs::File;
use std::io;
use std::os::{
    fd::{AsRawFd, FromRawFd},
    unix::ffi::OsStrExt,
};
use std::path::{Component, Path};

fn opened(fd: libc::c_int) -> io::Result<File> {
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a successful open/openat below returns a new owned descriptor.
    Ok(unsafe { File::from_raw_fd(fd) })
}

/// Open an already resolved anchor. Only the final component is protected.
pub fn open_anchor(name: &CStr) -> io::Result<File> {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: name is NUL-terminated and these flags never create a file.
    opened(unsafe { libc::open(name.as_ptr(), flags) })
}

/// Walk from / without following links, including in the supplied ancestors.
pub fn open_absolute_directory(path: &Path) -> io::Result<File> {
    if !path.is_absolute()
        || path
            .components()
            .any(|c| !matches!(c, Component::RootDir | Component::Normal(_)))
    {
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    let mut directory = open_anchor(c"/")?;
    for component in path.components() {
        if let Component::Normal(name) = component {
            directory = open_relative(&directory, name, true)?;
        }
    }
    Ok(directory)
}

/// Read one component without blocking on a FIFO or following a link.
pub fn open_relative(parent: &File, name: &OsStr, directory: bool) -> io::Result<File> {
    let name =
        CString::new(name.as_bytes()).map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?;
    open_read_at(parent, &name, directory)
}

/// As [open_relative], for callers with their own component conversion and errors.
pub fn open_read_at(parent: &File, name: &CStr, directory: bool) -> io::Result<File> {
    let bytes = name.to_bytes();
    if bytes.is_empty() || bytes == b"." || bytes == b".." || bytes.contains(&b'/') {
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    let mut flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK;
    if directory {
        flags |= libc::O_DIRECTORY;
    }
    // SAFETY: both arguments stay live through openat. No creation mode is required.
    opened(unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags) })
}

/// Visit raw names except . and .., advancing the directory's shared offset.
/// The visitor controls the scan budget and can stop before allocating more names.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn visit_names<E>(
    directory: &File,
    unavailable: E,
    mut visit: impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    struct Stream(*mut libc::DIR);
    impl Drop for Stream {
        fn drop(&mut self) {
            // SAFETY: this stream owns the successfully opened DIR and its descriptor.
            unsafe { libc::closedir(self.0) };
        }
    }
    let Ok(duplicate) = directory.try_clone() else {
        return Err(unavailable);
    };
    // SAFETY: the clone is live. fdopendir takes ownership only on success.
    let pointer = unsafe { libc::fdopendir(duplicate.as_raw_fd()) };
    if pointer.is_null() {
        return Err(unavailable);
    }
    std::mem::forget(duplicate);
    let stream = Stream(pointer);
    loop {
        // SAFETY: errno is local to this thread. Clear it to distinguish EOF from an error.
        #[cfg(target_os = "linux")]
        let errno = unsafe { libc::__errno_location() };
        #[cfg(target_os = "macos")]
        let errno = unsafe { libc::__error() };
        unsafe { *errno = 0 };
        // SAFETY: the stream is exclusive and alive until after this loop.
        let entry = unsafe { libc::readdir(stream.0) };
        if entry.is_null() {
            return if unsafe { *errno } == 0 {
                Ok(())
            } else {
                Err(unavailable)
            };
        }
        // SAFETY: d_name is NUL-terminated and used only until the next readdir.
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) }.to_bytes();
        if name != b"." && name != b".." {
            visit(name)?;
        }
    }
}
