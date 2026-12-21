use std::{io, path::Path};

use bamboo_domain::{
    ChildActorRuntimeWrite, ChildModelCallUsageReceipt, ProviderModelCallUsage,
    RootActorRuntimeWrite, RootModelCallUsageReceipt,
};
use chrono::{DateTime, Utc};
use serde::{de::DeserializeOwned, Serialize};
use uuid::Uuid;

use super::{
    sync_parent_directory_entry_blocking, validate_session_id, DurableWritePhase, SessionStoreV2,
    StagedReplacement,
};

use crate::model_usage::{Breakdown, ModelUsageSummary};

const SCHEMA_VERSION: u8 = 1;
const ROOT_RECEIPT_PREFIX: &str = "root-model-call-usage-";
const CHILD_RECEIPT_PREFIX: &str = "child-model-call-usage-";

fn root_receipt_filename(call_id: Uuid) -> String {
    format!("{ROOT_RECEIPT_PREFIX}{call_id}.json")
}

fn child_receipt_filename(call_id: Uuid) -> String {
    format!("{CHILD_RECEIPT_PREFIX}{call_id}.json")
}

fn read_receipt<T: DeserializeOwned>(
    path: &Path,
    schema_version: impl FnOnce(&T) -> u8,
) -> io::Result<Option<T>> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => {}
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid usage receipt file",
            ))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    }
    let receipt = serde_json::from_slice(&std::fs::read(path)?)?;
    if schema_version(&receipt) != SCHEMA_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported usage receipt schema",
        ));
    }
    Ok(Some(receipt))
}

// Only the directory flush is optional. Always order complete data before
// rename, even for statistics. A durable replay syncs an existing receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Receipt {
    Durable,
    Observation,
}

fn order_receipt(file: &std::fs::File) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: the borrowed file owns the descriptor for this call.
        // F_BARRIERFSYNC takes no pointer argument.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_BARRIERFSYNC) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if !matches!(
            error.raw_os_error(),
            Some(libc::ENOTSUP | libc::EINVAL | libc::ENOTTY)
        ) {
            return Err(error);
        }
    }
    file.sync_all()
}

/// The calling writer job holds the physical guards through the revalidation,
/// durable publication, and any failed-write cleanup.
fn commit_receipt<T: DeserializeOwned + Serialize + PartialEq>(
    path: &Path,
    receipt: &T,
    mode: Receipt,
    schema_version: impl FnOnce(&T) -> u8,
    revalidate: &dyn Fn() -> io::Result<()>,
) -> io::Result<()> {
    if let Some(existing) = read_receipt(path, schema_version)? {
        if &existing != receipt {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "model call ID already has a different usage receipt",
            ));
        }
        revalidate()?;
        // Finish a retry if the original rename landed before its
        // directory sync returned.
        return sync_parent_directory_entry_blocking(path);
    }
    let started = std::time::Instant::now();
    let bytes = serde_json::to_vec(receipt)?;
    let staged = StagedReplacement::prepare_for_publication(path, &bytes, None, order_receipt)?;
    let prepared = std::time::Instant::now();
    let mut checked = prepared;
    let mut replaced = prepared;
    staged.publish_with_directory_sync(mode == Receipt::Durable, |phase| {
        if phase == DurableWritePhase::BeforeReplace {
            revalidate()?;
            checked = std::time::Instant::now();
        } else if phase == DurableWritePhase::AfterReplace {
            replaced = std::time::Instant::now();
        }
        Ok(())
    })?;
    tracing::debug!(target: "bamboo.session_persistence", phase = "model_usage_receipt",
        prepare_us = prepared.duration_since(started).as_micros() as u64,
        publish_us = prepared.elapsed().as_micros() as u64,
        check_us = checked.duration_since(prepared).as_micros() as u64,
        rename_us = replaced.duration_since(checked).as_micros() as u64,
        parent_sync_us = replaced.elapsed().as_micros() as u64,
        ?mode, "Model usage receipt published");
    Ok(())
}

fn collect_run_usage<T: DeserializeOwned>(
    directory: &Path,
    prefix: &str,
    schema_version: fn(&T) -> u8,
    select: impl Fn(T, &str) -> io::Result<Option<ProviderModelCallUsage>>,
) -> io::Result<ModelUsageSummary> {
    let mut summary = Breakdown::default();
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with(prefix) || !name.ends_with(".json") {
            continue;
        }
        let receipt = read_receipt(&entry.path(), schema_version)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing usage receipt"))?;
        // The writer publishes one canonical file per call ID. Verify the
        // actor and filename before including a call in the requested run.
        if let Some(call) = select(receipt, name)? {
            summary.record(call)?;
        }
    }
    summary.finish()
}

impl SessionStoreV2 {
    pub(super) async fn commit_root_model_call_usage_impl(
        &self,
        owner: &RootActorRuntimeWrite,
        call: ProviderModelCallUsage,
        mode: Receipt,
    ) -> io::Result<()> {
        let mode = match call.status {
            bamboo_domain::ModelCallStatus::Success => mode,
            _ => Receipt::Durable,
        };
        validate_session_id(&owner.fence.actor_id)?;
        let path = self
            .sessions_dir
            .join(&owner.fence.actor_id)
            .join(root_receipt_filename(call.call_id));
        let receipt = RootModelCallUsageReceipt {
            schema_version: SCHEMA_VERSION,
            root_session_id: owner.fence.actor_id.clone(),
            session_created_at: owner.created_at,
            run_id: owner.fence.run_id.clone(),
            activation_attempt: owner.fence.attempt,
            call,
        };
        self.publish_root_actor_runtime_event_impl(
            owner,
            Box::new(move |revalidate| {
                commit_receipt(
                    &path,
                    &receipt,
                    mode,
                    |stored| stored.schema_version,
                    revalidate,
                )
            }),
        )
        .await
    }

    /// Look up the immutable receipt for a previously observed call ID.
    pub async fn load_root_model_call_usage(
        &self,
        root_session_id: &str,
        call_id: Uuid,
    ) -> io::Result<Option<RootModelCallUsageReceipt>> {
        validate_session_id(root_session_id)?;
        let root_session_id = root_session_id.to_owned();
        let path = self
            .sessions_dir
            .join(&root_session_id)
            .join(root_receipt_filename(call_id));
        tokio::task::spawn_blocking(move || {
            let receipt = read_receipt(&path, |stored: &RootModelCallUsageReceipt| {
                stored.schema_version
            })?;
            if receipt.as_ref().is_some_and(|receipt| {
                receipt.root_session_id != root_session_id || receipt.call.call_id != call_id
            }) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "usage receipt identity mismatch",
                ));
            }
            Ok(receipt)
        })
        .await
        .map_err(io::Error::other)?
    }

    /// Read the Root model subtotal for an exact session birth and run.
    /// Reads one receipt at a time without descending into Child directories.
    /// No matches yield zero calls. A live run can still publish further receipts.
    /// Malformed receipts and counter overflow return an error instead of a partial sum.
    pub async fn load_root_run_model_usage(
        &self,
        root_session_id: &str,
        session_created_at: DateTime<Utc>,
        run_id: &str,
    ) -> io::Result<ModelUsageSummary> {
        validate_session_id(root_session_id)?;
        if !bamboo_domain::valid_session_run_id(run_id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid run ID",
            ));
        }
        let directory = self.sessions_dir.join(root_session_id);
        let root_session_id = root_session_id.to_owned();
        let run_id = run_id.to_owned();
        tokio::task::spawn_blocking(move || {
            collect_run_usage(
                &directory,
                ROOT_RECEIPT_PREFIX,
                |receipt: &RootModelCallUsageReceipt| receipt.schema_version,
                |receipt, name| {
                    if receipt.root_session_id != root_session_id
                        || name != root_receipt_filename(receipt.call.call_id)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "usage receipt identity mismatch",
                        ));
                    }
                    Ok((receipt.session_created_at == session_created_at
                        && receipt.run_id == run_id)
                        .then_some(receipt.call))
                },
            )
        })
        .await
        .map_err(io::Error::other)?
    }

    pub(super) async fn commit_child_model_call_usage_impl(
        &self,
        owner: &ChildActorRuntimeWrite,
        call: ProviderModelCallUsage,
    ) -> io::Result<()> {
        validate_session_id(&owner.root_session_id)?;
        validate_session_id(&owner.fence.actor_id)?;
        let path = self
            .abs_path_from_rel(&Self::child_rel_path(
                &owner.root_session_id,
                &owner.fence.actor_id,
            ))
            .join(child_receipt_filename(call.call_id));
        let receipt = ChildModelCallUsageReceipt {
            schema_version: SCHEMA_VERSION,
            root_session_id: owner.root_session_id.clone(),
            child_session_id: owner.fence.actor_id.clone(),
            session_created_at: owner.created_at,
            run_id: owner.fence.run_id.clone(),
            activation_attempt: owner.fence.attempt,
            call,
        };
        self.publish_child_actor_runtime_event_impl(
            owner,
            Box::new(move |revalidate| {
                commit_receipt(
                    &path,
                    &receipt,
                    Receipt::Durable,
                    |stored| stored.schema_version,
                    revalidate,
                )
            }),
        )
        .await
    }

    /// Look up the immutable receipt for a previously observed Child call ID.
    pub async fn load_child_model_call_usage(
        &self,
        root_session_id: &str,
        child_session_id: &str,
        call_id: Uuid,
    ) -> io::Result<Option<ChildModelCallUsageReceipt>> {
        validate_session_id(root_session_id)?;
        validate_session_id(child_session_id)?;
        let path = self
            .abs_path_from_rel(&Self::child_rel_path(root_session_id, child_session_id))
            .join(child_receipt_filename(call_id));
        let root_session_id = root_session_id.to_owned();
        let child_session_id = child_session_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let receipt = read_receipt(&path, |stored: &ChildModelCallUsageReceipt| {
                stored.schema_version
            })?;
            if receipt.as_ref().is_some_and(|receipt| {
                receipt.root_session_id != root_session_id
                    || receipt.child_session_id != child_session_id
                    || receipt.call.call_id != call_id
            }) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "usage receipt identity mismatch",
                ));
            }
            Ok(receipt)
        })
        .await
        .map_err(io::Error::other)?
    }

    /// Read the model subtotal for one Child birth and native Child run.
    /// Use the Child's own run ID. Root run attribution is independent.
    /// As with the Root query, reports only committed receipts observed during
    /// this read, and fails on malformed receipts or counter overflow.
    pub async fn load_child_run_model_usage(
        &self,
        root_session_id: &str,
        child_session_id: &str,
        session_created_at: DateTime<Utc>,
        run_id: &str,
    ) -> io::Result<ModelUsageSummary> {
        validate_session_id(root_session_id)?;
        validate_session_id(child_session_id)?;
        if !bamboo_domain::valid_session_run_id(run_id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid run ID",
            ));
        }
        let directory =
            self.abs_path_from_rel(&Self::child_rel_path(root_session_id, child_session_id));
        let root_session_id = root_session_id.to_owned();
        let child_session_id = child_session_id.to_owned();
        let run_id = run_id.to_owned();
        tokio::task::spawn_blocking(move || {
            collect_run_usage(
                &directory,
                CHILD_RECEIPT_PREFIX,
                |receipt: &ChildModelCallUsageReceipt| receipt.schema_version,
                |receipt, name| {
                    if receipt.root_session_id != root_session_id
                        || receipt.child_session_id != child_session_id
                        || name != child_receipt_filename(receipt.call.call_id)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "usage receipt identity mismatch",
                        ));
                    }
                    Ok((receipt.session_created_at == session_created_at
                        && receipt.run_id == run_id)
                        .then_some(receipt.call))
                },
            )
        })
        .await
        .map_err(io::Error::other)?
    }
}

#[cfg(test)]
mod summary_tests;

#[cfg(test)]
mod tests {
    use bamboo_domain::{
        ActorActivationClaim, ActorActivationFinish, ActorDirectoryPort, ModelCallStatus,
        ModelTokenUsage, ProviderUsageEvidence, Session, Storage,
    };
    use chrono::Utc;

    use super::*;

    pub(super) async fn start(
        store: &SessionStoreV2,
        session: &Session,
        run_id: &str,
    ) -> RootActorRuntimeWrite {
        let now = Utc::now();
        let owner = store
            .claim_activation(&ActorActivationClaim {
                actor_id: session.id.clone(),
                run_id: run_id.into(),
                lease_owner: format!("worker-{run_id}"),
                lease_expires_at: now + chrono::TimeDelta::minutes(1),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        let fence = owner.fence();
        store.start_activation(&fence, Utc::now()).await.unwrap();
        RootActorRuntimeWrite {
            fence,
            created_at: session.created_at,
            conversation_generation: session.conversation_generation_observation(),
        }
    }

    #[tokio::test]
    async fn observation_usage_is_atomic_replayable_and_fenced() {
        let data = tempfile::tempdir().unwrap();
        let store = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
        let root = Session::new("usage-observation", "synthetic-model");
        store.save_session(&root).await.unwrap();
        let owner = start(&store, &root, "observation-run").await;
        let call = ProviderModelCallUsage {
            call_id: Uuid::new_v4(),
            provider_id: None,
            model_id: None,
            status: ModelCallStatus::Success,
            usage: ProviderUsageEvidence::Unavailable,
        };
        store
            .publish_root_observation_usage(&owner, call.clone())
            .await
            .unwrap();
        let peer = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
        let found = peer
            .load_root_model_call_usage(&root.id, call.call_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.call, call);
        peer.commit_root_model_call_usage(&owner, call.clone())
            .await
            .unwrap();
        let mut different = call.clone();
        different.model_id = Some("changed".into());
        let err = peer
            .publish_root_observation_usage(&owner, different)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        let mut stale = owner;
        stale.fence.run_id = "stale".into();
        let next = ProviderModelCallUsage {
            call_id: Uuid::new_v4(),
            ..call
        };
        assert!(peer
            .publish_root_observation_usage(&stale, next.clone())
            .await
            .is_err());
        assert!(store
            .load_root_model_call_usage(&root.id, next.call_id)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn root_model_call_usage_replays_once_across_writers_and_restart() {
        let data = tempfile::tempdir().unwrap();
        let first = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
        let root = Session::new("usage-root", "synthetic-model");
        first.save_session(&root).await.unwrap();
        let owner = start(&first, &root, "original-run").await;
        let second = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
        let call = ProviderModelCallUsage {
            call_id: Uuid::new_v4(),
            provider_id: Some("synthetic-provider".into()),
            model_id: Some("synthetic-model".into()),
            status: ModelCallStatus::Success,
            usage: ProviderUsageEvidence::Confirmed {
                counts: ModelTokenUsage {
                    cache_read_input_tokens: Some(0),
                    ..Default::default()
                },
                total_tokens: Some(11),
            },
        };
        let (a, b) = tokio::join!(
            first.commit_root_model_call_usage(&owner, call.clone()),
            second.commit_root_model_call_usage(&owner, call.clone())
        );
        a.unwrap();
        b.unwrap();
        drop(first);
        drop(second);

        let reopened = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
        reopened
            .commit_root_model_call_usage(&owner, call.clone())
            .await
            .unwrap();
        let orig = reopened
            .load_root_model_call_usage(&root.id, call.call_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(orig.run_id, owner.fence.run_id);
        assert_eq!(orig.activation_attempt, owner.fence.attempt);
        assert_eq!(orig.session_created_at, root.created_at);
        assert_eq!(orig.call, call);
        let mut different = call.clone();
        different.usage = ProviderUsageEvidence::Unavailable;
        assert_eq!(
            reopened
                .commit_root_model_call_usage(&owner, different)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists,
        );

        reopened
            .finish_activation(&owner.fence, Utc::now(), ActorActivationFinish::Succeeded)
            .await
            .unwrap();
        let replacement = start(&reopened, &root, "replacement-run").await;
        assert_eq!(
            reopened
                .commit_root_model_call_usage(&owner, call.clone())
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock,
        );
        assert_eq!(
            reopened
                .commit_root_model_call_usage(&replacement, call.clone())
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists,
        );
        let next = ProviderModelCallUsage {
            call_id: Uuid::new_v4(),
            ..call.clone()
        };
        assert_eq!(
            reopened
                .commit_root_model_call_usage(&owner, next.clone())
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock,
        );
        assert_eq!(
            reopened
                .load_root_model_call_usage(&root.id, next.call_id)
                .await
                .unwrap(),
            None
        );
        reopened
            .commit_root_model_call_usage(&replacement, next.clone())
            .await
            .unwrap();
        let new = reopened
            .load_root_model_call_usage(&root.id, next.call_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(new.run_id, replacement.fence.run_id);
        assert_eq!(new.activation_attempt, replacement.fence.attempt);
        assert_eq!(
            reopened
                .load_root_model_call_usage(&root.id, call.call_id)
                .await
                .unwrap(),
            Some(orig)
        );
        let usage_count = std::fs::read_dir(reopened.sessions_dir.join(&root.id))
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("root-model-call-usage-")
            })
            .count();
        assert_eq!(usage_count, 2);
        for run_id in [&owner.fence.run_id, &replacement.fence.run_id] {
            let usage = reopened
                .load_root_run_model_usage(&root.id, root.created_at, run_id)
                .await
                .unwrap();
            assert_eq!(usage.total.calls, 1);
            assert_eq!(usage.total.total_tokens.tokens, 11);
        }
    }
}
