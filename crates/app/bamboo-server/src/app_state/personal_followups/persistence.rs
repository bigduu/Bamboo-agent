//! Serialize the small, bounded owner file separately from runtime admission.
//! No on-disk value is sufficient to start a worker when the Host is created.
use super::super::proactive::{lock, save};
use super::{Book, Error, Owner};
use chrono::Utc;
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::{watch, Mutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

const MAX_BYTES: usize = 2 * 1024 * 1024;

pub(super) struct Local {
    pub book: Book,
    // Keep other Hosts sharing this data directory from claiming a copy of
    // the same follow-ups while this one is active.
    lock: Option<File>,
}

fn open(path: &Path, owner: Owner) -> io::Result<Local> {
    if !path.try_exists()? {
        return Ok(Local {
            book: Book::empty(owner),
            lock: None,
        });
    }
    let file = lock(path)?;
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_file() || meta.len() > MAX_BYTES as u64 {
        return Err(io::Error::other("Invalid follow-up storage"));
    }
    let mut book: Book = serde_json::from_slice(&fs::read(path)?)?;
    if book.owner != owner {
        book = Book::empty(owner);
    } else {
        book.settings
            .as_ref()
            .map(|s| s.validate())
            .transpose()
            .map_err(io::Error::other)?;
        book.reopen(Utc::now());
    }
    Ok(Local {
        book,
        lock: Some(file),
    })
}

pub(super) type Guard = OwnedMutexGuard<Option<Local>>;

pub(super) struct Store {
    path: PathBuf,
    state: Arc<Mutex<Option<Local>>>,
    pub changes: watch::Sender<u64>,
}

impl Store {
    pub fn new(data_dir: &Path) -> Self {
        Self {
            path: data_dir.join("personal-followups.json"),
            state: Arc::default(),
            changes: watch::channel(0).0,
        }
    }

    pub async fn access(&self) -> Guard {
        self.state.clone().lock_owned().await
    }

    pub async fn load(&self, guard: &mut Guard, owner: Owner) -> Result<(), Error> {
        if let Some(local) = guard.as_mut() {
            if local.book.owner != owner {
                local.book = Book::empty(owner);
            }
            return Ok(());
        }
        let path = self.path.clone();
        let state = tokio::task::spawn_blocking(move || open(&path, owner))
            .await
            .map_err(|_| Error::Unavailable)??;
        **guard = Some(state);
        Ok(())
    }

    /// Once started this commit owns the mutex, even if its HTTP request
    /// disconnects. Publish memory and wake hints only after atomic replace.
    pub async fn commit(
        &self,
        mut guard: Guard,
        next: Book,
        shutdown: CancellationToken,
        notify: bool,
    ) -> Result<(), Error> {
        let path = self.path.clone();
        let changes = self.changes.clone();
        tokio::task::spawn_blocking(move || {
            let local = guard.as_mut().ok_or(Error::Unavailable)?;
            if local.lock.is_none() {
                let file = lock(&path)?;
                if path.try_exists()? {
                    // A second Host wrote between our first read and edit.
                    *guard = None;
                    return Err(Error::Conflict);
                }
                local.lock = Some(file);
            }
            if shutdown.is_cancelled() {
                return Err(Error::Unavailable);
            }
            if let Err(error) = save(&path, &next, MAX_BYTES) {
                local.book.suspend();
                // Even a normally silent acknowledgement or proposal must
                // interrupt any in-flight check if we have disarmed the Host.
                changes.send_modify(|sequence| *sequence = sequence.wrapping_add(1));
                return Err(error.into());
            }
            local.book = next;
            if notify {
                changes.send_modify(|sequence| *sequence = sequence.wrapping_add(1));
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }
}
