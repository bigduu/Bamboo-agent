//! A level-triggered change notification on the exact opened Main. Readers
//! only test readiness. No reader consumes a change that another must observe.
use std::fs::File;
use std::os::fd::AsRawFd;

use kqueue::{EventFilter, FilterFlag, Watcher};

pub(in crate::v2) struct ChangeWatch(Watcher);

impl ChangeWatch {
    pub(in crate::v2) fn start(file: &File) -> Option<Self> {
        let mut watcher = Watcher::new().ok()?;
        // SAFETY: the queue owns this live descriptor. Keep it out of tool execs.
        if unsafe { libc::fcntl(watcher.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
            return None;
        }
        watcher.disable_clears();
        watcher
            .add_file(
                file,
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
        watcher.watch().ok()?;
        Some(Self(watcher))
    }

    pub(in crate::v2) fn unchanged(&self) -> bool {
        let mut poll = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one live pollfd, zero timeout. Any error or event is a miss.
        unsafe { libc::poll(&mut poll, 1, 0) == 0 }
    }
}
