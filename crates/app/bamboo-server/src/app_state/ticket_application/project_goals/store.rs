//! Publish a reservation before a physical send. Only one Host can open the portfolio,
//! and no in-memory mutex spans a provider call or Worker execution.
use super::*;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    sync::OnceLock,
};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard};

const MAX_BYTES: usize = 4 * 1024 * 1024;

pub(super) struct Local {
    pub book: Portfolio,
    _lock: File,
}

impl Local {
    fn open(path: &Path) -> Result<Self, Error> {
        fs::create_dir_all(path.parent().ok_or(Error::Unavailable)?)?;
        let file = proactive::lock(path)?;
        let book = if path.try_exists()? {
            let meta = fs::symlink_metadata(path)?;
            if !meta.file_type().is_file() || meta.len() > MAX_BYTES as u64 {
                return Err(Error::Unavailable);
            }
            let mut book: Portfolio =
                serde_json::from_slice(&fs::read(path)?).map_err(|_| Error::Unavailable)?;
            if book.projects.len() > MAX_PROJECTS || book.reports.len() > MAX_REPORTS {
                return Err(Error::Unavailable);
            }
            for entry in book.projects.values_mut() {
                entry.interrupt_check();
                entry
                    .goal
                    .target
                    .validate()
                    .map_err(|_| Error::Unavailable)?;
                if !valid_language(&entry.goal.language) || entry.goal.steps.len() > 6 {
                    return Err(Error::Unavailable);
                }
            }
            book
        } else {
            Portfolio::default()
        };
        Ok(Self { book, _lock: file })
    }
}

pub(super) type Guard = OwnedMutexGuard<Option<Local>>;

pub(in crate::app_state::ticket_application) struct Service {
    path: PathBuf,
    pub(super) state: Arc<Mutex<Option<Local>>>,
    pub(super) inspected: OnceLock<()>,
    pub(super) instance: Uuid,
    pub(super) wake: Arc<Notify>,
    pub(super) host: OnceLock<CancellationToken>,
}

impl Service {
    pub(in crate::app_state::ticket_application) fn new(root: &Path) -> Self {
        Self {
            path: root.join("orchestration").join("project-goals-v1.json"),
            state: Arc::default(),
            inspected: OnceLock::new(),
            instance: Uuid::new_v4(),
            wake: Arc::default(),
            host: OnceLock::new(),
        }
    }

    pub(super) fn shutdown(&self) -> Result<&CancellationToken, Error> {
        self.host
            .get()
            .filter(|token| !token.is_cancelled())
            .ok_or(Error::Unavailable)
    }

    /// Snapshot only the scopes that need a new owner grant. Take this once,
    /// before activation starts: ordinary goal reads already hold the book
    /// while consulting project activity, so the reverse lock order is unsafe.
    pub(in crate::app_state::ticket_application) async fn startup_holds(
        &self,
    ) -> Result<impl Fn(&ProjectManifest) -> bool + Send + 'static, Error> {
        let mut held = BTreeMap::new();
        // Keep a fresh profile lazy. There is no reason to create a goal
        // store or acquire its file lock for a Host with no saved goals.
        if tokio::fs::try_exists(&self.path).await? {
            let guard = self.access().await?;
            let book = &guard.as_ref().ok_or(Error::Unavailable)?.book;
            let now = Utc::now();
            for (id, entry) in &book.projects {
                if entry.goal.status == Status::Active
                    && !entry.running()
                    && !entry.goal.expired(now)
                {
                    held.insert(id.clone(), entry.scope.clone());
                }
            }
        }
        Ok(move |project: &ProjectManifest| {
            held.get(&project.id)
                .is_some_and(|saved| *saved == scope(project))
        })
    }

    pub(super) async fn access(&self) -> Result<Guard, Error> {
        let mut guard = self.state.clone().lock_owned().await;
        if guard.is_none() {
            let path = self.path.clone();
            *guard = Some(
                tokio::task::spawn_blocking(move || Local::open(&path))
                    .await
                    .map_err(|_| Error::Unavailable)??,
            );
        }
        Ok(guard)
    }

    pub(super) async fn commit(
        &self,
        mut guard: Guard,
        next: Portfolio,
        notify: bool,
    ) -> Result<(), Error> {
        let path = self.path.clone();
        let wake = self.wake.clone();
        let shutdown = self.shutdown()?.clone();
        // Own the guard through replace even if the requester disconnects.
        tokio::task::spawn_blocking(move || {
            let local = guard.as_mut().ok_or(Error::Unavailable)?;
            if shutdown.is_cancelled() {
                return Err(Error::Unavailable);
            }
            if proactive::save(&path, &next, MAX_BYTES).is_err() {
                for entry in local.book.projects.values_mut() {
                    entry.revoke();
                }
                return Err(Error::Unavailable);
            }
            local.book = next;
            if notify {
                wake.notify_one();
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }
}
