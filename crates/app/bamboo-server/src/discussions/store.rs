use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use crate::error::AppError;
use bamboo_config::config_store::AtomicFileStore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

use super::{internal, Activity, Binding, Group, Result};

#[derive(Default, Serialize, Deserialize)]
pub(super) struct State {
    pub groups: BTreeMap<Uuid, Group>,
    #[serde(default)]
    pub archived: BTreeMap<Uuid, Group>,
    #[serde(default)]
    pub deleted: BTreeSet<Uuid>,
    // The primary binding supplies the member identity for posts from the local UI.
    pub bindings: BTreeMap<Uuid, Binding>,
    #[serde(default)]
    pub local_members: BTreeMap<Uuid, Vec<Binding>>,
}

impl State {
    pub fn group_bindings(&self, id: Uuid) -> impl Iterator<Item = &Binding> {
        self.bindings
            .get(&id)
            .into_iter()
            .chain(self.local_members.get(&id).into_iter().flatten())
    }

    pub fn group_bindings_mut(&mut self, id: Uuid) -> impl Iterator<Item = &mut Binding> {
        self.bindings
            .get_mut(&id)
            .into_iter()
            .chain(self.local_members.get_mut(&id).into_iter().flatten())
    }
}

#[derive(Clone)]
pub(super) struct Store {
    file: AtomicFileStore,
    activity_cache: Arc<Mutex<Option<ActivitySnapshot>>>,
    guest_budget: Arc<Semaphore>,
    // The blocking disk operation owns this admission even if its HTTP waiter disconnects.
    _guest_admission: Option<Arc<OwnedSemaphorePermit>>,
}

struct ActivitySnapshot {
    modified: SystemTime,
    bytes: u64,
    loaded: Instant,
    rooms: Vec<Activity>,
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

impl Store {
    pub fn new(home: &Path) -> Self {
        Self {
            file: AtomicFileStore::new(home.join("discussions-v1.json")).sensitive(true),
            activity_cache: Arc::new(Mutex::new(None)),
            guest_budget: Arc::new(Semaphore::new(2)),
            _guest_admission: None,
        }
    }

    pub fn for_guest(&self) -> Result<Self> {
        let permit = self
            .guest_budget
            .clone()
            .try_acquire_owned()
            .map_err(|_| AppError::RateLimited("Discussion guest service is busy".into()))?;
        let mut store = self.clone();
        store._guest_admission = Some(Arc::new(permit));
        Ok(store)
    }

    fn load(&self) -> Result<(Vec<u8>, State)> {
        match std::fs::read(self.file.path()) {
            Ok(bytes) => {
                let state = serde_json::from_slice(&bytes).map_err(internal)?;
                Ok((bytes, state))
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Ok((Vec::new(), State::default())),
            Err(error) => Err(internal(error)),
        }
    }

    pub async fn read<T, F>(&self, read: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(State) -> Result<T> + Send + 'static,
    {
        let store = self.clone();
        tokio::task::spawn_blocking(move || read(store.load()?.1))
            .await
            .map_err(internal)?
    }

    pub async fn activity(&self) -> Result<Vec<Activity>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut cache = store.activity_cache.lock().map_err(internal)?;
            let metadata = match std::fs::metadata(store.file.path()) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    *cache = None;
                    return Ok(Vec::new());
                }
                Err(error) => return Err(internal(error)),
            };
            let modified = metadata.modified().ok();
            let bytes = metadata.len();
            // Bound stale data even on filesystems with coarse modification timestamps.
            if let Some(snapshot) = cache.as_ref().filter(|snapshot| {
                Some(snapshot.modified) == modified
                    && snapshot.bytes == bytes
                    && snapshot.loaded.elapsed() < Duration::from_secs(30)
            }) {
                return Ok(snapshot.rooms.clone());
            }
            let rooms = store.load()?.1.discussion_activity();
            *cache = modified.map(|modified| ActivitySnapshot {
                modified,
                bytes,
                loaded: Instant::now(),
                rooms: rooms.clone(),
            });
            Ok(rooms)
        })
        .await
        .map_err(internal)?
    }

    pub async fn update<T, F>(&self, edit: F) -> Result<T>
    where
        T: Send + 'static,
        F: Fn(&mut State) -> Result<T> + Send + 'static,
    {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            for _ in 0..16 {
                let (previous, mut state) = store.load()?;
                let result = edit(&mut state)?;
                let bytes = serde_json::to_vec(&state).map_err(internal)?;
                if bytes == previous
                    || store
                        .file
                        .write_bytes_if_hash(&digest(&previous), &bytes)
                        .map_err(internal)?
                {
                    *store.activity_cache.lock().map_err(internal)? = None;
                    return Ok(result);
                }
            }
            Err(internal("discussion state remained busy"))
        })
        .await
        .map_err(internal)?
    }
}
