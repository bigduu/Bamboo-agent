use std::{
    io,
    sync::{Arc, Mutex as StdMutex},
};

use tokio::sync::{Mutex, OwnedMutexGuard};

/// Close a live route whose detached work has no process replacement
/// certificate. Once it dispatches, the process cannot prove its tails ended.
#[derive(Clone, Default)]
pub(crate) struct UntrackedUpdateAdmission(Arc<Mutex<DispatchState>>);

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum DispatchState {
    #[default]
    Unused,
    Dispatched,
    Closed,
}

impl UntrackedUpdateAdmission {
    /// Let a periodic producer skip its tick while admission is held.
    pub(crate) fn try_enter(&self) -> Option<DispatchPermit> {
        let guard = self.0.clone().try_lock_owned().ok()?;
        (*guard != DispatchState::Closed).then_some(DispatchPermit(guard))
    }

    pub(crate) async fn record_dispatch(&self) -> io::Result<()> {
        self.enter().await?.record_dispatch();
        Ok(())
    }

    pub(crate) async fn enter(&self) -> io::Result<DispatchPermit> {
        let state = self.0.clone().lock_owned().await;
        if *state == DispatchState::Closed {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "Host dispatch is closed for a planned update",
            ));
        }
        Ok(DispatchPermit(state))
    }

    pub(crate) fn try_hold(
        &self,
        busy_message: &str,
        unsupported_message: &str,
    ) -> io::Result<DispatchHold> {
        let guard = self
            .0
            .clone()
            .try_lock_owned()
            .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, busy_message))?;
        if *guard != DispatchState::Unused {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                unsupported_message,
            ));
        }
        Ok(DispatchHold(guard))
    }
}

pub(crate) struct DispatchPermit(OwnedMutexGuard<DispatchState>);

impl DispatchPermit {
    pub(crate) fn record_dispatch(&mut self) {
        *self.0 = DispatchState::Dispatched;
    }
}

pub(crate) struct DispatchHold(OwnedMutexGuard<DispatchState>);

impl DispatchHold {
    pub(crate) fn close(mut self) {
        *self.0 = DispatchState::Closed;
    }
}

/// The managed Host pauses new work and waits for admitted owners to finish
/// before replacing the process.
#[derive(Clone, Default)]
pub(crate) struct TrackedUpdateAdmission(Arc<StdMutex<TrackedAdmissionState>>);

#[derive(Default)]
struct TrackedAdmissionState {
    mode: TrackedAdmissionMode,
    active: usize,
}

#[derive(Default, PartialEq, Eq)]
enum TrackedAdmissionMode {
    #[default]
    Open,
    Preparing,
    Closed,
}

impl TrackedUpdateAdmission {
    pub(crate) fn enter(&self) -> io::Result<TrackedDispatch> {
        self.enter_while_preparing(|| false)
    }

    /// A drain control may enter preparation while its work is still active.
    /// Evaluate that condition under the same lock used to observe readiness.
    pub(crate) fn enter_while_preparing(
        &self,
        work_is_active: impl FnOnce() -> bool,
    ) -> io::Result<TrackedDispatch> {
        let mut state = self.0.lock().expect("tracked update admission lock");
        if state.mode != TrackedAdmissionMode::Open
            && !(state.mode == TrackedAdmissionMode::Preparing && work_is_active())
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "Host dispatch is closed for a planned update",
            ));
        }
        state.active += 1;
        Ok(TrackedDispatch(Arc::clone(&self.0)))
    }

    pub(crate) fn pause_for_update(&self) -> Option<TrackedUpdateHold> {
        let mut state = self.0.lock().expect("tracked update admission lock");
        if state.mode != TrackedAdmissionMode::Open {
            return None;
        }
        state.mode = TrackedAdmissionMode::Preparing;
        Some(TrackedUpdateHold(Arc::clone(&self.0)))
    }
}

pub(crate) struct TrackedDispatch(Arc<StdMutex<TrackedAdmissionState>>);

impl Drop for TrackedDispatch {
    fn drop(&mut self) {
        let mut state = self.0.lock().expect("tracked update admission lock");
        state.active -= 1;
    }
}

pub(crate) struct TrackedUpdateHold(Arc<StdMutex<TrackedAdmissionState>>);

impl TrackedUpdateHold {
    pub(crate) fn is_idle(&self) -> bool {
        self.is_idle_when(|| true)
    }

    pub(crate) fn is_idle_when(&self, work_is_idle: impl FnOnce() -> bool) -> bool {
        let state = self.0.lock().expect("tracked update admission lock");
        state.active == 0 && work_is_idle()
    }

    pub(crate) fn close(&mut self) {
        let mut state = self.0.lock().expect("tracked update admission lock");
        debug_assert_eq!(state.active, 0);
        state.mode = TrackedAdmissionMode::Closed;
    }
}

impl Drop for TrackedUpdateHold {
    fn drop(&mut self) {
        let mut state = self.0.lock().expect("tracked update admission lock");
        if state.mode == TrackedAdmissionMode::Preparing {
            state.mode = TrackedAdmissionMode::Open;
        }
    }
}
