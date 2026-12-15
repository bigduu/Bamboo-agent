//! Teardown for the adapter, its bundled CLI and delegated tool processes.
#[cfg(unix)]
use std::collections::HashSet;
use std::time::Duration;
use tokio::process::Child;
const SIGTERM_WAIT: Duration = Duration::from_secs(5);
/// Owns a CLI process and its process group for the entire activation. Async
/// TERM/KILL cleanup may itself be dropped by the transport cancellation bound;
/// the fallback must therefore live in the owner, not only in that future.
/// Commands wrapped here must be spawned with `process_group(0)` on Unix.
pub(crate) struct ProcessTreeChild {
    child: Child,
    #[cfg(unix)]
    pgid: Option<libc::pid_t>,
    #[cfg(unix)]
    terminating_descendants: Vec<libc::pid_t>,
}

impl ProcessTreeChild {
    pub(crate) fn new(child: Child) -> Self {
        Self {
            #[cfg(unix)]
            pgid: child.id().map(|pid| pid as libc::pid_t),
            child,
            #[cfg(unix)]
            terminating_descendants: Vec::new(),
        }
    }
}

impl std::ops::Deref for ProcessTreeChild {
    type Target = Child;

    fn deref(&self) -> &Child {
        &self.child
    }
}

impl std::ops::DerefMut for ProcessTreeChild {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.child
    }
}

impl Drop for ProcessTreeChild {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid {
            // Capture descendants before killing the leader, including tools
            // that created their own group. Retain the earlier TERM snapshot:
            // those processes may already have been reparented during shutdown.
            if self.child.id().is_some() {
                self.terminating_descendants
                    .extend(descendant_processes(pgid));
            }
            for &pid in self.terminating_descendants.iter().rev() {
                signal_process(pid, ProcessSignal::Kill);
            }
            signal_process_group(pgid, ProcessSignal::Kill);
        }
        let _ = self.child.start_kill();
    }
}

#[derive(Clone, Copy)]
enum ProcessSignal {
    Term,
    Kill,
}

#[cfg(unix)]
fn signal_process_group(pgid: libc::pid_t, signal: ProcessSignal) {
    let signal = match signal {
        ProcessSignal::Term => libc::SIGTERM,
        ProcessSignal::Kill => libc::SIGKILL,
    };
    // SAFETY: the pgid is from our child and build_command created a new
    // process group with that child as leader. ESRCH is harmless.
    unsafe {
        libc::kill(-pgid, signal);
    }
}

#[cfg(unix)]
fn signal_process(pid: libc::pid_t, signal: ProcessSignal) {
    let signal = match signal {
        ProcessSignal::Term => libc::SIGTERM,
        ProcessSignal::Kill => libc::SIGKILL,
    };
    // SAFETY: the pid comes from the OS process table. ESRCH is harmless.
    unsafe {
        libc::kill(pid, signal);
    }
}

#[cfg(unix)]
fn descendant_processes(root: libc::pid_t) -> Vec<libc::pid_t> {
    use sysinfo::{ProcessesToUpdate, System};

    let mut system = match System::new() {
        Ok(system) => system,
        Err(error) => {
            tracing::warn!(%error, "ACP: could not inspect child process tree");
            return Vec::new();
        }
    };
    system.refresh_processes(ProcessesToUpdate::All, true);
    let mut known = HashSet::from([root]);
    let mut descendants = Vec::new();
    loop {
        let mut added = false;
        for (pid, process) in system.processes() {
            let pid = pid.as_u32() as libc::pid_t;
            let parent = process
                .parent()
                .map(|parent| parent.as_u32() as libc::pid_t);
            if !known.contains(&pid) && parent.is_some_and(|parent| known.contains(&parent)) {
                known.insert(pid);
                descendants.push(pid);
                added = true;
            }
        }
        if !added {
            break;
        }
    }
    descendants
}

#[cfg(unix)]
fn process_exists(pid: libc::pid_t) -> bool {
    // SAFETY: signal 0 only probes whether the process exists.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[cfg(unix)]
fn process_group_exists(pgid: libc::pid_t) -> bool {
    // SAFETY: signal 0 only probes whether the process group exists.
    if unsafe { libc::kill(-pgid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[cfg(unix)]
pub(crate) async fn terminate_child(child: &mut ProcessTreeChild) {
    let Some(pgid) = child.id().map(|pid| pid as libc::pid_t) else {
        return;
    };
    // the agent may launch a sandbox/tool command in a NEW process group. Capture
    // the full descendant tree before terminating the the agent leader; otherwise
    // those commands are reparented to init and escape a group-only signal.
    let descendants = descendant_processes(pgid);
    child.terminating_descendants = descendants.clone();
    for &pid in descendants.iter().rev() {
        signal_process(pid, ProcessSignal::Term);
    }
    signal_process_group(pgid, ProcessSignal::Term);
    let deadline = tokio::time::Instant::now() + SIGTERM_WAIT;
    loop {
        // Reap the leader when it exits, but keep tracking its process group
        // and any descendants the agent placed in independent groups.
        let _ = child.try_wait();
        if !process_group_exists(pgid) && !descendants.iter().copied().any(process_exists) {
            let _ = child.wait().await;
            child.pgid = None;
            child.terminating_descendants.clear();
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    for &pid in descendants.iter().rev() {
        signal_process(pid, ProcessSignal::Kill);
    }
    signal_process_group(pgid, ProcessSignal::Kill);
    let _ = child.start_kill();
    let _ = child.wait().await;
}

#[cfg(not(unix))]
pub(crate) async fn terminate_child(child: &mut ProcessTreeChild) {
    if tokio::time::timeout(SIGTERM_WAIT, child.wait())
        .await
        .is_ok()
    {
        return;
    }
    let _ = child.start_kill();
    let _ = child.wait().await;
}
