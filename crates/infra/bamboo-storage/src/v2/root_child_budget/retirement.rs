//! Live history comes directly from canonical Child mains and Actor attempt
//! counters. Only deletion needs a journal. The tree lock serializes readers,
//! births and deletion. The one pending retirement is charged iff its Main
//! disappeared, including when the Host stopped midway through deletion.

use std::{
    io,
    path::{Path, PathBuf},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::fs;

use super::super::{
    durable_atomic_write_blocking, owned_filesystem_job, validate_session_id, SessionStoreV2,
};

const FILE: &str = ".child-retirements-v1.json";

#[derive(Serialize, Deserialize)]
struct Retirements {
    root_id: String,
    root_created_at: DateTime<Utc>,
    births: u64,
    activations: u64,
    pending: Option<Retiring>,
}

#[derive(Serialize, Deserialize)]
struct Retiring {
    id: String,
    attempts: u64,
}

async fn main_exists(directory: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(directory.join("session.json")).await {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(io::Error::other("invalid retiring Child Main")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

impl Retirements {
    async fn save(
        &self,
        path: PathBuf,
        ownership: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        let bytes = serde_json::to_vec(self)?;
        owned_filesystem_job(ownership, move || {
            durable_atomic_write_blocking(&path, &bytes, |_| Ok(()))
        })
        .await
    }
}

impl SessionStoreV2 {
    fn tracks_retirements(&self) -> bool {
        self.root_child_budget.max_births.is_some()
            || self.root_child_budget.max_activations.is_some()
    }

    async fn retirements(&self, root_id: &str) -> io::Result<(Retirements, Option<String>)> {
        let root = self.sessions_dir.join(root_id);
        let path = root.join(FILE);
        let root_created_at = self
            .canonical_root_birth(root_id)
            .await?
            .ok_or_else(|| io::Error::other("missing Child budget Root"))?;
        let mut totals: Retirements = match fs::symlink_metadata(&path).await {
            Ok(metadata) if metadata.is_file() && metadata.len() <= 4096 => {
                serde_json::from_slice(&fs::read(path).await?)?
            }
            Ok(_) => return Err(io::Error::other("invalid Child retirement journal")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Retirements {
                root_id: root_id.into(),
                root_created_at,
                births: 0,
                activations: 0,
                pending: None,
            },
            Err(error) => return Err(error),
        };
        if totals.root_id != root_id || totals.root_created_at != root_created_at {
            return Err(io::Error::other("Child retirement Root identity changed"));
        }
        let mut removed = None;
        if let Some(pending) = totals.pending.take() {
            validate_session_id(&pending.id)?;
            if !main_exists(&root.join("children").join(&pending.id)).await? {
                totals.births = totals.births.saturating_add(1);
                totals.activations = totals.activations.saturating_add(pending.attempts);
                removed = Some(pending.id);
            }
        }
        Ok((totals, removed))
    }

    pub(super) async fn retired_activations(&self, root_id: &str) -> io::Result<u64> {
        Ok(self.retirements(root_id).await?.0.activations)
    }

    pub(super) async fn retired_before_birth(
        &self,
        root_id: &str,
        id: &str,
        ownership: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<u64> {
        if !self.tracks_retirements() {
            return Ok(0);
        }
        let (totals, removed) = self.retirements(root_id).await?;
        // Fold the last removal before reusing its directory, even when only
        // the activation budget is configured.
        if removed.as_deref() == Some(id) {
            totals
                .save(self.sessions_dir.join(root_id).join(FILE), ownership)
                .await?;
        }
        Ok(totals.births)
    }

    pub(in super::super) async fn record_retiring_child(
        &self,
        root_id: &str,
        id: &str,
        directory: &Path,
        ownership: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        if !self.tracks_retirements() || !main_exists(directory).await? {
            return Ok(());
        }
        let (mut totals, _) = self.retirements(root_id).await?;
        let (_, attempts) = self
            .child_activation_usage(id, root_id, directory, Utc::now(), true)
            .await
            .map_err(io::Error::other)?;
        totals.pending = Some(Retiring {
            id: id.to_owned(),
            attempts,
        });
        totals
            .save(self.sessions_dir.join(root_id).join(FILE), ownership)
            .await
    }
}
