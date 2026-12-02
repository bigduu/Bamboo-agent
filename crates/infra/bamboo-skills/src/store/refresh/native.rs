//! A single level-triggered kqueue covers a bounded catalog on macOS.
//! Polling never consumes the notification. All users see edits immediately.
use super::Inputs;
use kqueue::{EventFilter, FilterFlag, Watcher};
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::LazyLock;

static HELD: AtomicUsize = AtomicUsize::new(0);
static LIMIT: LazyLock<usize> = LazyLock::new(|| {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the output is a properly sized rlimit.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0 {
        (limit.rlim_cur / 8).min(1024) as usize
    } else {
        0
    }
});
struct Slots(usize);
impl Drop for Slots {
    fn drop(&mut self) {
        HELD.fetch_sub(self.0, Ordering::Relaxed);
    }
}
pub(super) struct Watch {
    queue: Watcher,
    _files: Vec<File>,
    _slots: Slots,
}
impl Watch {
    pub(super) fn start(inputs: &Inputs) -> Option<Self> {
        let count = 1 + inputs.0.values().flatten().count();
        // Watch handles also pin unlinked inodes until the next refresh.
        if count > 384
            || inputs
                .0
                .values()
                .flatten()
                .map(|s| s.len)
                .try_fold(0u64, u64::checked_add)?
                > 8 * 1024 * 1024
        {
            return None;
        }
        let held = HELD.fetch_add(count, Ordering::Relaxed);
        let slots = Slots(count);
        if held + count > *LIMIT {
            return None;
        }
        let mut queue = Watcher::new().ok()?;
        // SAFETY: the watcher owns the live queue descriptor.
        if unsafe { libc::fcntl(queue.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
            return None;
        }
        queue.disable_clears();
        let mut files = Vec::with_capacity(count - 1);
        for (path, stamp) in &inputs.0 {
            let Some(stamp) = stamp else {
                continue;
            };
            let file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_EVTONLY)
                .open(path)
                .ok()?;
            if !stamp.matches(&file.metadata().ok()?) {
                return None;
            }
            queue
                .add_file(
                    &file,
                    EventFilter::EVFILT_VNODE,
                    FilterFlag::NOTE_WRITE
                        | FilterFlag::NOTE_EXTEND
                        | FilterFlag::NOTE_ATTRIB
                        | FilterFlag::NOTE_LINK
                        | FilterFlag::NOTE_DELETE
                        | FilterFlag::NOTE_RENAME
                        | FilterFlag::NOTE_REVOKE,
                )
                .ok()?;
            files.push(file);
        }
        queue.watch().ok()?;
        Some(Self {
            queue,
            _files: files,
            _slots: slots,
        })
    }
    pub(super) fn unchanged(&self) -> bool {
        let mut fd = libc::pollfd {
            fd: self.queue.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one initialized pollfd. Errors and pending events invalidate.
        unsafe { libc::poll(&mut fd, 1, 0) == 0 }
    }
}
