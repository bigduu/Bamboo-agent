//! The Host's bounded, private checkpoint of one selected run's visible output.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use bamboo_engine::runtime::execution::visible_messages::SelectedRunOutputSnapshot;
use chrono::{DateTime, Utc};
use fs2::FileExt;
use sha2::{Digest, Sha256};

const RETENTION: Duration = Duration::from_secs(300);
const MAX_RECORDS: usize = 64;
const MAX_RECORD_BYTES: usize = 512 * 1024;

pub(super) struct RetainedOutput {
    directory: PathBuf,
}

impl RetainedOutput {
    pub(super) fn new(app_data_dir: &Path) -> Self {
        Self {
            directory: app_data_dir.join("selected-run-output-v1"),
        }
    }

    pub(super) async fn read(
        &self,
        session_id: &str,
        run_id: &str,
        birth: DateTime<Utc>,
    ) -> io::Result<Option<SelectedRunOutputSnapshot>> {
        let path = self.directory.join(record_name(session_id, run_id, birth));
        let directory = self.directory.clone();
        tokio::task::spawn_blocking(move || {
            let Some(record) = read_record(&path, false)? else {
                return Ok(None);
            };
            sync_directory(&directory)?;
            Ok(Some(record.snapshot))
        })
        .await
        .map_err(io::Error::other)?
    }

    pub(super) async fn retain(
        &self,
        snapshot: SelectedRunOutputSnapshot,
    ) -> io::Result<SelectedRunOutputSnapshot> {
        let directory = self.directory.clone();
        tokio::task::spawn_blocking(move || retain_record(&directory, snapshot, sync_directory))
            .await
            .map_err(io::Error::other)?
    }
}

fn record_name(session_id: &str, run_id: &str, birth: DateTime<Utc>) -> String {
    let mut digest = Sha256::new();
    digest.update((session_id.len() as u64).to_be_bytes());
    digest.update(session_id.as_bytes());
    digest.update((run_id.len() as u64).to_be_bytes());
    digest.update(run_id.as_bytes());
    digest.update(birth.timestamp().to_be_bytes());
    digest.update(birth.timestamp_subsec_nanos().to_be_bytes());
    format!("{}.json", hex::encode(digest.finalize()))
}

struct Checkpoint {
    snapshot: SelectedRunOutputSnapshot,
    modified: SystemTime,
}

fn read_record(path: &Path, include_expired: bool) -> io::Result<Option<Checkpoint>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let modified = file.metadata()?.modified()?;
    if !include_expired && expired(modified, SystemTime::now()) {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    file.take((MAX_RECORD_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(io::Error::other(
            "Selected output checkpoint exceeds its byte limit",
        ));
    }
    Ok(Some(Checkpoint {
        snapshot: serde_json::from_slice(&bytes)?,
        modified,
    }))
}

fn expired(modified_at: SystemTime, now: SystemTime) -> bool {
    now.duration_since(modified_at)
        .is_ok_and(|age| age >= RETENTION)
}

fn retain_record(
    directory: &Path,
    mut snapshot: SelectedRunOutputSnapshot,
    confirm_publication: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<SelectedRunOutputSnapshot> {
    fs::create_dir_all(directory)?;
    // Serialize compare, prune and publish across Hosts sharing this data dir.
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(directory.join("lock"))?;
    FileExt::lock_exclusive(&lock)?;

    let identity = &snapshot.identity;
    let path = directory.join(record_name(
        &identity.session_id,
        &identity.run_id,
        identity.session_created_at,
    ));
    if let Some(Checkpoint {
        snapshot: previous,
        modified,
    }) = read_record(&path, true)?
    {
        if previous.identity != *identity {
            return Err(io::Error::other(
                "Selected output checkpoint identity differs",
            ));
        }
        if previous.output.version > snapshot.output.version
            || (previous.output.version == snapshot.output.version
                && (previous.final_status.is_some() || snapshot.final_status.is_none()))
        {
            if !expired(modified, SystemTime::now()) {
                // A previous attempt may have renamed the file and failed
                // at the directory barrier. Confirm it before acknowledging.
                confirm_publication(directory)?;
                return Ok(previous);
            }
            // The live read needs fresh evidence even when the visible
            // version is unchanged and its old checkpoint has expired.
            snapshot = previous;
        }
    }
    let bytes = serde_json::to_vec(&snapshot)?;
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(io::Error::other(
            "Selected output checkpoint exceeds its byte limit",
        ));
    }
    prune(directory, &path)?;
    let mut pending = tempfile::Builder::new()
        .prefix("pending-")
        .tempfile_in(directory)?;
    pending.write_all(&bytes)?;
    pending.as_file().sync_all()?;
    pending.persist(&path).map_err(|error| error.error)?;
    confirm_publication(directory)?;
    Ok(snapshot)
}

#[cfg(unix)]
fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_: &Path) -> io::Result<()> {
    Ok(())
}

fn prune(directory: &Path, replacing: &Path) -> io::Result<()> {
    let now = SystemTime::now();
    let mut retained = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        if path == replacing || !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("pending-") {
            fs::remove_file(path)?;
        } else if name.strip_suffix(".json").is_some_and(|hash| {
            hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
        }) {
            let modified = entry.metadata()?.modified()?;
            if expired(modified, now) {
                fs::remove_file(path)?;
            } else {
                retained.push((modified, path));
            }
        }
    }
    retained.sort_unstable();
    let remove_count = retained.len().saturating_sub(MAX_RECORDS - 1);
    for (_, path) in retained.into_iter().take(remove_count) {
        fs::remove_file(path)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_engine::runtime::execution::visible_messages::{
        SelectedRunFinalStatus, SelectedRunOutputIdentity, VisibleMessageSnapshot,
    };

    fn snapshot(run_id: &str, version: u64) -> SelectedRunOutputSnapshot {
        SelectedRunOutputSnapshot {
            identity: SelectedRunOutputIdentity {
                session_id: "root".into(),
                run_id: run_id.into(),
                session_created_at: DateTime::UNIX_EPOCH,
                conversation_ledger_sha256: None,
                message_id: bamboo_domain::SessionMessageId::new(),
                ingress_seq: 1,
            },
            output: VisibleMessageSnapshot {
                version,
                messages: Vec::new(),
                terminal: None,
                history_committed: false,
            },
            truncated: false,
            final_status: None,
            suspended: false,
            run_created_at: None,
            provider_usage: None,
            provider_usage_details: None,
        }
    }

    fn retain(
        directory: &Path,
        record: SelectedRunOutputSnapshot,
    ) -> io::Result<SelectedRunOutputSnapshot> {
        retain_record(directory, record, sync_directory)
    }

    #[test]
    fn run_output_retention_retry_waits_for_the_directory_barrier() {
        let directory = tempfile::tempdir().unwrap();
        let directory = directory.path();
        let record = snapshot("terminal", 5);
        for _ in 0..2 {
            let failure = retain_record(directory, record.clone(), |_| {
                Err(io::Error::other("injected directory sync failure"))
            });
            assert_eq!(
                failure.unwrap_err().to_string(),
                "injected directory sync failure"
            );
        }
        assert_eq!(retain(directory, record.clone()).unwrap(), record);
    }

    #[test]
    fn run_output_retention_orders_concurrent_versions_and_keeps_exact_final_status() {
        let directory = tempfile::tempdir().unwrap();
        let first = snapshot("same-run", 5);
        let mut final_record = first.clone();
        final_record.final_status = Some(SelectedRunFinalStatus::Completed);
        let mut delayed = first.clone();
        delayed.output.version = 4;
        std::thread::scope(|scope| {
            for candidate in [first.clone(), final_record.clone(), delayed.clone()] {
                scope.spawn(|| retain(directory.path(), candidate).unwrap());
            }
        });
        assert_eq!(retain(directory.path(), first).unwrap(), final_record);
        assert_eq!(retain(directory.path(), delayed).unwrap(), final_record);
    }

    #[test]
    fn run_output_retention_bounds_the_number_of_records_and_prunes_expired_output() {
        let directory = tempfile::tempdir().unwrap();
        let directory = directory.path();
        let oldest = directory.join(record_name("root", "old", DateTime::UNIX_EPOCH));
        let expired_path = directory.join(record_name("root", "expired", DateTime::UNIX_EPOCH));
        retain(directory, snapshot("old", 1)).unwrap();
        retain(directory, snapshot("expired", 1)).unwrap();
        let now = SystemTime::now();
        for (path, age) in [(&oldest, 60), (&expired_path, RETENTION.as_secs() + 1)] {
            OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(now - Duration::from_secs(age))
                .unwrap();
        }
        assert!(read_record(&expired_path, false).unwrap().is_none());
        for index in 0..MAX_RECORDS {
            retain(directory, snapshot(&index.to_string(), 1)).unwrap();
        }
        assert!(!oldest.exists());
        assert!(!expired_path.exists());
        let count = fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .count();
        assert_eq!(count, MAX_RECORDS);
    }
}
