//! Root-scoped admission based on the canonical Child directories and leases.

use std::io;
use std::num::NonZeroU32;
use std::path::PathBuf;

use bamboo_domain::ActorDirectoryError;
use chrono::{DateTime, Utc};
use tokio::fs;

use super::{validate_session_id, SessionStoreV2};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RootChildBudget {
    /// Retained durable Child identities, including stopped children.
    pub max_descendants: Option<NonZeroU32>,
    /// Reserved or running Child activations with unexpired leases.
    pub max_active: Option<NonZeroU32>,
}

impl SessionStoreV2 {
    async fn child_budget_directory(&self, root_id: &str) -> io::Result<Option<fs::ReadDir>> {
        let path = self.sessions_dir.join(root_id).join("children");
        match fs::symlink_metadata(&path).await {
            Ok(metadata) if metadata.is_dir() => Ok(Some(fs::read_dir(path).await?)),
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Root Child collection is not a directory",
            )),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The caller retains the Root tree lock through first Main publication.
    pub(super) async fn check_child_birth_budget(&self, root_id: &str) -> io::Result<()> {
        let Some(limit) = self.root_child_budget.max_descendants else {
            return Ok(());
        };
        let Some(mut directory) = self.child_budget_directory(root_id).await? else {
            return Ok(());
        };
        for _ in 0..limit.get() {
            if next_durable_child(&mut directory).await?.is_none() {
                return Ok(());
            }
        }
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("root child descendant limit reached (limit {limit})"),
        ))
    }

    /// The current Child's writer and the Root tree lock remain held through
    /// the lease publication. An idempotent claim never calls this check.
    pub(super) async fn check_child_activation_budget(
        &self,
        root_id: &str,
        actor_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), ActorDirectoryError> {
        let Some(limit) = self.root_child_budget.max_active else {
            return Ok(());
        };
        let read_error = |error: io::Error| ActorDirectoryError::Storage(error.to_string());
        let Some(mut directory) = self
            .child_budget_directory(root_id)
            .await
            .map_err(read_error)?
        else {
            return Ok(());
        };
        let mut active = 0;
        while let Some((id, dir)) = next_durable_child(&mut directory)
            .await
            .map_err(read_error)?
        {
            if id == actor_id
                || !self
                    .child_has_live_activation(&id, root_id, &dir, now)
                    .await?
            {
                continue;
            }
            active += 1;
            if active == limit.get() {
                return Err(ActorDirectoryError::RootChildAdmissionLimit);
            }
        }
        Ok(())
    }
}

async fn next_durable_child(directory: &mut fs::ReadDir) -> io::Result<Option<(String, PathBuf)>> {
    while let Some(entry) = directory.next_entry().await? {
        let Ok(id) = entry.file_name().into_string() else {
            continue;
        };
        if validate_session_id(&id).is_err() || !entry.file_type().await?.is_dir() {
            continue;
        }
        let path = entry.path();
        match fs::symlink_metadata(path.join("session.json")).await {
            Ok(metadata) if metadata.is_file() => return Ok(Some((id, path))),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Root Child has an invalid Main file",
                ));
            }
            // A directory prepared by another writer before it reaches the
            // tree lock does not represent a committed Child yet.
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

#[cfg(test)]
#[path = "root_child_budget_tests.rs"]
mod tests;
