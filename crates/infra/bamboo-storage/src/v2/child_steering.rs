//! A local Child steering obligation is admitted by one durable replacement.

use bamboo_domain::{
    AdmissionCommit, AdmissionGate, ChildSteeringKey, ChildSteeringPhase, ChildSteeringRecord,
};
use tokio::io::AsyncReadExt;

use super::*;

const STEERING_DIRECTORY: &str = "child-steering";
const CURRENT_RECORD: &str = "current.json";
const MAX_RECORD_BYTES: u64 = 2 * 1024 * 1024;
const DRAFT_OPERATION: &str = "runtime.child_steering_draft_operation";

/// Serializes steering replay across Hosts without holding a Session writer
/// lock across an Inbox or draft commit on that same Child.
pub struct ChildSteeringJournal {
    child_id: String,
    directory: PathBuf,
    lock: Arc<std::fs::File>,
}

impl SessionStoreV2 {
    /// Append or read the exact draft under the same physical writer used by
    /// normal Child saves and Actor transitions, including other Hosts.
    pub async fn commit_stopped_child_steering_draft(
        &self,
        root_id: &str,
        record: &ChildSteeringRecord,
        runner_active: bool,
    ) -> io::Result<Option<Session>> {
        record.validate().map_err(other_io_error)?;
        let ChildSteeringPhase::Stopped { message } = &record.phase else {
            return Err(other_io_error(
                "Child steering draft requires a confirmed stop",
            ));
        };
        if record.auto_run
            || self
                .read_child_steering(&record.key.child_id)
                .await?
                .as_ref()
                != Some(record)
        {
            return Err(other_io_error(
                "Child steering draft requires its admitted operation",
            ));
        }
        let started = Instant::now();
        validate_session_id(root_id)?;
        let child_id = &record.key.child_id;
        let lifecycle = self.lock_default_writer_lifecycle().await?;
        let task = self.lock_runtime_task_sidecar_shared().await?;
        let writer = self
            .acquire_session_write_lock(child_id, SaveKind::Full)
            .await?;
        let loaded = async {
            let parent = self
                .peer_delivery_control_session(&record.key.parent_id, root_id)
                .await?;
            let child = self.peer_delivery_session(child_id, root_id).await?;
            Ok::<_, io::Error>((parent, child))
        }
        .await;
        let (parent, mut child) = match loaded {
            Ok(sessions) => sessions,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !record.key.matches_sessions(&parent, &child) {
            return Ok(None);
        }

        let mut draft = Message::user(message.clone());
        draft.id = record.key.draft_message_id();
        if let Some(previous) = child
            .messages
            .iter()
            .find(|previous| previous.id == draft.id)
        {
            if previous.role != Role::User || previous.content != draft.content {
                return Err(other_io_error("Child steering draft receipt conflicts"));
            }
            sync_directory(&self.abs_path_from_rel(&Self::child_rel_path(root_id, child_id)))
                .await?;
            return Ok(Some(child));
        }

        let operation = record.key.operation_id();
        let status = child.last_run_status();
        let exact_predecessor = child.child_launch_generation() == record.predecessor_generation
            && status
                .as_deref()
                .is_some_and(child_wait_control_plane::terminal);
        // The full writer publishes runtime before Main. Only this operation's
        // sidecar may carry the same draft generation before its message.
        let own_partial_write = record.predecessor_generation.checked_add(1)
            == Some(child.child_launch_generation())
            && status.as_deref() == Some("pending")
            && child.metadata.get(DRAFT_OPERATION) == Some(&operation);
        if runner_active
            || child.recoverable_child_launch_generation().is_some()
            || !(exact_predecessor || own_partial_write)
            || !self.steering_actor_still_stopped(&child, record).await?
        {
            return Ok(None);
        }
        if exact_predecessor {
            child
                .advance_child_launch_generation()
                .ok_or_else(|| other_io_error("Child launch generation exhausted"))?;
        }
        child.metadata.insert(DRAFT_OPERATION.into(), operation);
        child.add_message(draft.clone());
        child.set_last_run_status("pending");
        child.clear_last_run_error();
        let mut guards = DefaultWriterGuards::shared(lifecycle, task, writer);
        Arc::get_mut(&mut guards)
            .expect("fresh Child draft writer")
            .child_steering_draft = Some(draft);
        self.save_session_after_lock(&child, started, &guards, None)
            .await?;
        self.peer_delivery_session(child_id, root_id)
            .await
            .map(Some)
    }

    fn child_steering_directory(&self, child_id: &str) -> io::Result<PathBuf> {
        validate_session_id(child_id)?;
        Ok(self.bamboo_home_dir.join(STEERING_DIRECTORY).join(child_id))
    }

    pub async fn lock_child_steering(&self, child_id: &str) -> io::Result<ChildSteeringJournal> {
        self.open_child_steering(child_id, SessionLockWait::Wait)
            .await
    }

    pub async fn try_lock_child_steering(
        &self,
        child_id: &str,
    ) -> io::Result<Option<ChildSteeringJournal>> {
        match self
            .open_child_steering(child_id, SessionLockWait::Try)
            .await
        {
            Ok(journal) => Ok(Some(journal)),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn open_child_steering(
        &self,
        child_id: &str,
        wait: SessionLockWait,
    ) -> io::Result<ChildSteeringJournal> {
        let directory = self.child_steering_directory(child_id)?;
        fs::create_dir_all(&directory).await?;
        sync_parent_directory_entry(&directory).await?;
        sync_parent_directory_entry(&self.bamboo_home_dir.join(STEERING_DIRECTORY)).await?;
        let lock =
            Self::open_session_write_lock_file_at(directory.join("writer.lock"), wait).await?;
        // Reconfirm any previously published name before driving the operation.
        sync_directory(&directory).await?;
        Ok(ChildSteeringJournal {
            child_id: child_id.to_owned(),
            directory,
            lock: Arc::new(lock),
        })
    }

    pub async fn read_child_steering(
        &self,
        child_id: &str,
    ) -> io::Result<Option<ChildSteeringRecord>> {
        let directory = self.child_steering_directory(child_id)?;
        read_record(&directory.join(CURRENT_RECORD), child_id).await
    }

    /// Read only the steering namespace during boot. Ordinary Children do
    /// not need a full Session load or a new scheduler entry.
    pub async fn child_steering_ids(&self) -> io::Result<Vec<String>> {
        let mut entries = match fs::read_dir(self.bamboo_home_dir.join(STEERING_DIRECTORY)).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let mut children = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_dir() {
                if let Some(id) = entry.file_name().to_str() {
                    validate_session_id(id)?;
                    children.push(id.to_owned());
                }
            }
        }
        Ok(children)
    }
}

impl ChildSteeringJournal {
    pub async fn current(&self) -> io::Result<Option<ChildSteeringRecord>> {
        read_record(&self.directory.join(CURRENT_RECORD), &self.child_id).await
    }

    pub async fn receipt(&self, key: &ChildSteeringKey) -> io::Result<Option<ChildSteeringRecord>> {
        if key.child_id != self.child_id {
            return Err(other_io_error("Child steering journal target changed"));
        }
        let record = read_record(&self.receipt_path(key), &self.child_id).await?;
        if record
            .as_ref()
            .is_some_and(|record| record.key != *key || record.phase.is_pending())
        {
            return Err(other_io_error(
                "Child steering receipt does not match its operation",
            ));
        }
        Ok(record)
    }

    /// The original cancellation fence is consumed by the visible rename.
    /// A failure syncing that rename leaves an exact operation for readback.
    pub async fn admit(
        &self,
        record: &ChildSteeringRecord,
        admission: &AdmissionGate,
    ) -> io::Result<AdmissionCommit<()>> {
        if !matches!(record.phase, ChildSteeringPhase::Accepted { .. }) {
            return Err(other_io_error(
                "Child steering admission requires an accepted intent",
            ));
        }
        let bytes = self.encode(record)?;
        if let Some(previous) = self.current().await? {
            if previous.phase.is_pending() || previous.key == record.key {
                return Err(other_io_error(
                    "Child steering already has an operation to reconcile",
                ));
            }
            // Keep the last status inspectable until its replacement actually
            // commits. A cancelled successor must leave the previous receipt usable.
            self.write_record(self.receipt_path(&previous.key), self.encode(&previous)?)
                .await?;
        }
        let to = self.directory.join(CURRENT_RECORD);
        let gate = admission.clone();
        owned_filesystem_job(&self.lock, move || gated_replace(&to, &bytes, &gate)).await
    }

    pub async fn advance(&self, next: &ChildSteeringRecord) -> io::Result<()> {
        let previous = self
            .current()
            .await?
            .filter(|record| record.same_operation(next))
            .ok_or_else(|| other_io_error("Child steering operation changed"))?;
        if previous == *next {
            return sync_directory(&self.directory).await;
        }
        let legal = matches!(
            (&previous.phase, &next.phase),
            (
                ChildSteeringPhase::Accepted { .. },
                ChildSteeringPhase::Stopped { .. }
            ) | (
                ChildSteeringPhase::Accepted { .. },
                ChildSteeringPhase::Failed { .. }
            ) | (
                ChildSteeringPhase::Stopped { .. },
                ChildSteeringPhase::Delivered { .. }
            ) | (
                ChildSteeringPhase::Stopped { .. },
                ChildSteeringPhase::Failed { .. }
            )
        );
        if !legal {
            return Err(other_io_error("Invalid Child steering phase transition"));
        }
        self.write_record(self.directory.join(CURRENT_RECORD), self.encode(next)?)
            .await
    }

    fn receipt_path(&self, key: &ChildSteeringKey) -> PathBuf {
        self.directory
            .join(format!("receipt-{}.json", key.operation_id()))
    }

    fn encode(&self, record: &ChildSteeringRecord) -> io::Result<Vec<u8>> {
        if record.key.child_id != self.child_id {
            return Err(other_io_error("Child steering journal target changed"));
        }
        record.validate().map_err(other_io_error)?;
        let bytes = serde_json::to_vec(record)?;
        if bytes.len() as u64 > MAX_RECORD_BYTES {
            return Err(other_io_error(
                "Child steering record exceeds its storage limit",
            ));
        }
        Ok(bytes)
    }

    async fn write_record(&self, path: PathBuf, bytes: Vec<u8>) -> io::Result<()> {
        owned_filesystem_job(&self.lock, move || {
            durable_atomic_write_blocking(&path, &bytes, |_| Ok(()))
        })
        .await
    }
}

async fn read_record(path: &Path, child_id: &str) -> io::Result<Option<ChildSteeringRecord>> {
    let file = match fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(MAX_RECORD_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        return Err(other_io_error(
            "Child steering record exceeds its storage limit",
        ));
    }
    let record: ChildSteeringRecord = serde_json::from_slice(&bytes)?;
    record.validate().map_err(other_io_error)?;
    if record.key.child_id != child_id {
        return Err(other_io_error("Child steering journal target changed"));
    }
    Ok(Some(record))
}

fn gated_replace(
    path: &Path,
    bytes: &[u8],
    gate: &AdmissionGate,
) -> io::Result<AdmissionCommit<()>> {
    use std::io::Write;

    let staging = path.with_extension(format!("staged.{}", Uuid::new_v4()));
    let result = (|| {
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&staging)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        match gate.commit(|| {
            atomic_rename_blocking(&staging, path)?;
            Ok::<_, io::Error>(sync_parent_directory_entry_blocking(path))
        })? {
            AdmissionCommit::Committed(sync) => {
                sync?;
                Ok(AdmissionCommit::Committed(()))
            }
            AdmissionCommit::Cancelled => Ok(AdmissionCommit::Cancelled),
            AdmissionCommit::AlreadyCommitted => Ok(AdmissionCommit::AlreadyCommitted),
        }
    })();
    if !matches!(result, Ok(AdmissionCommit::Committed(()))) {
        let _ = std::fs::remove_file(staging);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::ChildSteeringInput;

    fn record(call_id: &str) -> ChildSteeringRecord {
        let created_at = chrono::Utc::now();
        ChildSteeringRecord::accept(
            ChildSteeringKey {
                parent_id: "parent".into(),
                parent_created_at: created_at,
                child_id: "child".into(),
                child_created_at: created_at,
                tool_call_id: call_id.into(),
            },
            "old-run".into(),
            3,
            None,
            ChildSteeringInput {
                tool_call_id: call_id,
                message: "next step",
                auto_run: false,
                wait_if_queued: false,
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn child_steering_journal_preserves_receipts_across_cancelled_replacement_and_reopen() {
        let home = tempfile::tempdir().unwrap();
        let first = SessionStoreV2::new(home.path().into()).await.unwrap();
        let reopened = SessionStoreV2::new(home.path().into()).await.unwrap();
        let active = first.lock_child_steering("child").await.unwrap();
        assert!(reopened
            .try_lock_child_steering("child")
            .await
            .unwrap()
            .is_none());

        let mut original = record("original");
        let gate = AdmissionGate::default();
        assert_eq!(
            active.admit(&original, &gate).await.unwrap(),
            AdmissionCommit::Committed(())
        );
        assert!(gate.is_committed());
        original.phase = ChildSteeringPhase::Stopped {
            message: "next step".into(),
        };
        active.advance(&original).await.unwrap();
        drop(active);

        let active = reopened.lock_child_steering("child").await.unwrap();
        assert_eq!(active.current().await.unwrap(), Some(original.clone()));
        original.phase = ChildSteeringPhase::Delivered {
            receipt: serde_json::json!({"child_session_id":"child", "status":"pending"}),
        };
        active.advance(&original).await.unwrap();

        let replacement = record("replacement");
        let cancelled = AdmissionGate::default();
        cancelled.cancel_if_pending();
        assert_eq!(
            active.admit(&replacement, &cancelled).await.unwrap(),
            AdmissionCommit::Cancelled
        );
        assert_eq!(active.current().await.unwrap(), Some(original.clone()));
        assert_eq!(
            active.receipt(&original.key).await.unwrap(),
            Some(original.clone())
        );

        assert_eq!(
            active
                .admit(&replacement, &AdmissionGate::default())
                .await
                .unwrap(),
            AdmissionCommit::Committed(())
        );
        assert_eq!(active.current().await.unwrap(), Some(replacement));
        assert_eq!(active.receipt(&original.key).await.unwrap(), Some(original));
    }
}
