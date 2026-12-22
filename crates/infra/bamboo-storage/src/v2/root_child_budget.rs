//! Root-scoped admission based on the canonical Child directories and leases.

use std::io;
use std::num::NonZeroU32;
use std::path::PathBuf;

use bamboo_domain::{ActorDirectoryError, Session, SessionKind};
use chrono::{DateTime, Utc};
use tokio::fs;

mod retirement;

use super::{validate_session_id, SessionStoreV2, RUNTIME_SIDECAR_FILE};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RootChildBudget {
    /// Retained durable Child identities, including stopped children.
    pub max_descendants: Option<NonZeroU32>,
    /// Reserved or running Child activations with unexpired leases.
    pub max_active: Option<NonZeroU32>,
    /// All committed births, including deleted Children.
    pub max_births: Option<NonZeroU32>,
    /// One credit per committed activation attempt, across all placements.
    pub max_activations: Option<NonZeroU32>,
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
    pub(super) async fn check_child_birth(
        &self,
        child: &Session,
        ownership: &(impl Clone + Send + Sync + 'static),
    ) -> io::Result<()> {
        let root_id = &child.root_session_id;
        let resident_name = child.metadata.get("resident_name").filter(|name| {
            !name.trim().is_empty()
                && child.parent_session_id.as_deref() == Some(root_id.as_str())
                && child.authority_identity.is_ordinary()
        });
        let limit = self.root_child_budget.max_descendants;
        let births = self.root_child_budget.max_births;
        let retired = self
            .retired_before_birth(root_id, &child.id, ownership)
            .await?;
        let check_births = |retained: u64| {
            if births.is_some_and(|cap| retired.saturating_add(retained) >= u64::from(cap.get())) {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "root cumulative child birth budget exhausted",
                ));
            }
            Ok(())
        };
        check_births(0)?;
        if limit.is_none() && births.is_none() && resident_name.is_none() {
            return Ok(());
        }
        let Some(mut directory) = self.child_budget_directory(root_id).await? else {
            return Ok(());
        };
        let mut descendants = 0;
        while let Some((id, path)) = next_durable_child(&mut directory).await? {
            descendants += 1;
            check_births(descendants)?;
            if let Some(limit) = limit {
                if descendants >= u64::from(limit.get()) {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        format!("root child descendant limit reached (limit {limit})"),
                    ));
                }
            }
            if let Some(name) = resident_name {
                // A resident can be durable before its index row is available.
                // Read the compact control state, with Main as the legacy fallback.
                let existing =
                    match Self::read_runtime_sidecar_at(&path.join(RUNTIME_SIDECAR_FILE), &id)
                        .await?
                    {
                        Some(session) => session,
                        None => {
                            Self::load_session_main_at(&path.join("session.json"))
                                .await?
                                .0
                        }
                    };
                if existing.id == id
                    && existing.kind == SessionKind::Child
                    && existing.root_session_id == *root_id
                    && existing.parent_session_id == child.parent_session_id
                    && existing
                        .parent_created_at
                        .zip(child.parent_created_at)
                        .is_none_or(|(prior, incoming)| prior == incoming)
                    && existing.metadata.get("resident_name") == Some(name)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("resident Child '{name}' already exists"),
                    ));
                }
            }
        }
        Ok(())
    }

    /// The current Child's writer and the Root tree lock remain held through
    /// the lease publication. An idempotent claim never calls this check.
    pub(super) async fn check_child_activation_budget(
        &self,
        root_id: &str,
        actor_id: &str,
        now: DateTime<Utc>,
        new_attempt: bool,
    ) -> Result<(), ActorDirectoryError> {
        let limit = self.root_child_budget.max_active;
        // Repairing an expired lease rechecks capacity but never spends again.
        let credits = self
            .root_child_budget
            .max_activations
            .filter(|_| new_attempt);
        if limit.is_none() && credits.is_none() {
            return Ok(());
        }
        let read_error = |error: io::Error| ActorDirectoryError::Storage(error.to_string());
        let mut spent = if let Some(cap) = credits {
            let used = self
                .retired_activations(root_id)
                .await
                .map_err(read_error)?;
            if used >= u64::from(cap.get()) {
                return Err(ActorDirectoryError::RootChildActivationBudget);
            }
            used
        } else {
            0
        };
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
            if id == actor_id && credits.is_none() {
                continue;
            }
            let (live, attempts) = self
                .child_activation_usage(&id, root_id, &dir, now, credits.is_some())
                .await?;
            if let Some(cap) = credits {
                spent = spent.saturating_add(attempts);
                if spent >= u64::from(cap.get()) {
                    return Err(ActorDirectoryError::RootChildActivationBudget);
                }
            }
            if live && id != actor_id {
                active += 1;
                if limit.is_some_and(|cap| active >= cap.get()) {
                    return Err(ActorDirectoryError::RootChildAdmissionLimit);
                }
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
