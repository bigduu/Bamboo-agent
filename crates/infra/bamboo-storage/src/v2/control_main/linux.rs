//! One queue per validated inode. Leave every event (including overflow and
//! watch removal) pending so concurrent readers always see the same miss.
use std::ffi::CString;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

pub(super) struct ChangeWatch(OwnedFd);

impl ChangeWatch {
    pub(super) fn start(file: &File) -> Option<Self> {
        // Remote and userspace filesystems may change without local events.
        let mut fs = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: file is live and the output has the exact statfs layout.
        if unsafe { libc::fstatfs(file.as_raw_fd(), fs.as_mut_ptr()) } != 0 {
            return None;
        }
        // SAFETY: fstatfs initialized the structure on success.
        let kind = unsafe { fs.assume_init() }.f_type;
        if !matches!(
            kind,
            libc::EXT4_SUPER_MAGIC
                | libc::BTRFS_SUPER_MAGIC
                | libc::XFS_SUPER_MAGIC
                | libc::TMPFS_MAGIC
                | libc::OVERLAYFS_SUPER_MAGIC
        ) {
            return None;
        }

        // Resolve the descriptor, not the pathname that a writer could replace.
        let path = CString::new(format!("/proc/self/fd/{}", file.as_raw_fd())).ok()?;
        // SAFETY: only the returned descriptor is transferred to OwnedFd.
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
        if fd < 0 {
            return None;
        }
        // SAFETY: this is the sole owner of a newly allocated descriptor.
        let queue = unsafe { OwnedFd::from_raw_fd(fd) };
        let mask = libc::IN_MODIFY
            | libc::IN_ATTRIB
            | libc::IN_CLOSE_WRITE
            | libc::IN_MOVE_SELF
            | libc::IN_DELETE_SELF;
        // SAFETY: both descriptors and the terminated proc path are live.
        let wd = unsafe { libc::inotify_add_watch(fd, path.as_ptr(), mask) };
        (wd >= 0).then_some(Self(queue))
    }

    pub(super) fn unchanged(&self) -> bool {
        let mut poll = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one writable pollfd. Errors and any readiness invalidate.
        unsafe { libc::poll(&mut poll, 1, 0) == 0 }
    }
}
