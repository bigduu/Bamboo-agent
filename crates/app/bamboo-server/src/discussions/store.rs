use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::Path;

use bamboo_config::config_store::AtomicFileStore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{internal, Binding, Group, Result};

#[derive(Default, Serialize, Deserialize)]
pub(super) struct State {
    pub groups: BTreeMap<Uuid, Group>,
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
pub(super) struct Store(AtomicFileStore);

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

impl Store {
    pub fn new(home: &Path) -> Self {
        Self(AtomicFileStore::new(home.join("discussions-v1.json")).sensitive(true))
    }

    fn load(&self) -> Result<(Vec<u8>, State)> {
        match std::fs::read(self.0.path()) {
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
                        .0
                        .write_bytes_if_hash(&digest(&previous), &bytes)
                        .map_err(internal)?
                {
                    return Ok(result);
                }
            }
            Err(internal("discussion state remained busy"))
        })
        .await
        .map_err(internal)?
    }
}
