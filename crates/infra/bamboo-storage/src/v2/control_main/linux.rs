//! One queue per validated inode. Leave every event (including overflow and
//! watch removal) pending so concurrent readers always see the same miss.
use std::ffi::CString;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

pub(super) struct ChangeWatch(OwnedFd);

impl ChangeWatch {
    pub(super) fn start(file: &File) -> Option<Self> {
        // Remote and userspace filesystems may change without local events.
        // Overlayfs mappings can pin only the backing file: a read lease on
        // the overlay inode may succeed while a writable mapping survives.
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
        // Decline before decoding when leases are unavailable or a writer
        // is already present. The final path probe repeats this after fill.
        (wd >= 0 && no_writers(file)).then_some(Self(queue))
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

// A dirty MAP_SHARED page can change again without new timestamps or
// inotify events. A writable mapping retains the writer even after close(2).
// Probe only on fresh descriptions, never on a retained cache entry.
// IN_CLOSE_WRITE covers a writer that disappeared since the watch started.
pub(super) fn no_writers(file: &File) -> bool {
    let fd = file.as_raw_fd();
    // Linux UAPI F_SETSIG (not exported by libc on our targets). A racing
    // open can break even a momentary lease. Use an ignored standard signal
    // instead of SIGIO, without installing or changing process handlers.
    const F_SETSIG: libc::c_int = 10;
    let mut action = std::mem::MaybeUninit::<libc::sigaction>::uninit();
    // SAFETY: null act only queries the disposition. Read it only on success.
    if unsafe { libc::sigaction(libc::SIGURG, std::ptr::null(), action.as_mut_ptr()) } != 0 {
        return false;
    }
    // SAFETY: sigaction initialized the output above.
    let handler = unsafe { action.assume_init() }.sa_sigaction;
    if handler != libc::SIG_DFL && handler != libc::SIG_IGN {
        return false;
    }
    // SAFETY: fd is live and these operations take integer arguments.
    // No reads, locks or waits between acquisition and release. On failure
    // the caller never retains the description in the cache.
    unsafe {
        libc::fcntl(fd, F_SETSIG, libc::SIGURG) == 0
            && libc::fcntl(fd, libc::F_SETLEASE, libc::F_RDLCK) == 0
            && libc::fcntl(fd, libc::F_SETLEASE, libc::F_UNLCK) == 0
    }
}
