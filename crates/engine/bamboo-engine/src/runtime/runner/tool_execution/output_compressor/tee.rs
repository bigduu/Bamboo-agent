//! Secret-screened output recovery files for the compression runtime.
//!
//! Ordinary output is saved unchanged. Credential-like output items are omitted
//! using the existing AutoDream predicate. Filenames contain no tool arguments.
//! Actual tee writes schedule an opportunistic expiry sweep once an hour.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use bamboo_compression::TokenCounter;
use bamboo_config::paths::bamboo_dir;
use tokio::io::AsyncWriteExt;

use crate::auto_dream_privacy::contains_secret_like_value;

const MIN_SAVINGS_BYTES: usize = 500;
const DEFAULT_RETENTION_DAYS: u64 = 30;
const SECONDS_PER_DAY: u64 = 24 * 60 * 60;
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60 * 60);
const RETENTION_ENV: &str = "BAMBOO_TEE_RETENTION_DAYS";
const REDACTED_OUTPUT: &str = "[tee output omitted: credential-like content detected]\n";
static LAST_CLEANUP: Mutex<Option<Instant>> = Mutex::new(None);
const STAGE_PREFIX: &str = ".mcp-read-";
const STAGE_SUFFIX: &str = ".pending";
const STAGE_RANDOM_LEN: usize = 16;

fn is_projection_stage(filename: &std::ffi::OsStr) -> bool {
    filename
        .to_str()
        .and_then(|name| name.strip_prefix(STAGE_PREFIX))
        .and_then(|name| name.strip_suffix(STAGE_SUFFIX))
        .is_some_and(|id| {
            id.len() == STAGE_RANDOM_LEN && id.bytes().all(|b| b.is_ascii_alphanumeric())
        })
}

/// A staged file is deleted automatically on cancellation or failed admission.
/// The model-visible filename does not exist until the last policy check passes.
pub(crate) struct StagedProjection {
    pending: tempfile::TempPath,
    destination: PathBuf,
    read_path: String,
}

impl StagedProjection {
    pub(crate) fn read_path(&self) -> &str {
        &self.read_path
    }

    pub(crate) fn publish(self) -> Result<(), &'static str> {
        let root = self
            .destination
            .parent()
            .and_then(Path::parent)
            .ok_or("invalid evidence scope")?;
        self.pending
            .persist_noclobber(&self.destination)
            .map_err(|_| "evidence publish failed")?;
        schedule_cleanup(
            root,
            retention_from_days(std::env::var(RETENTION_ENV).ok().as_deref()),
        );
        Ok(())
    }
}

/// Require recoverable evidence even below the optional compressor's
/// savings threshold. Never label a redaction notice as evidence.
pub(crate) async fn stage_projection(
    root: &Path,
    session_id: &str,
    original: &str,
) -> Result<StagedProjection, &'static str> {
    if session_id.is_empty()
        || session_id.len() > 128
        || !session_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err("unsupported evidence scope");
    }
    if contains_secret_like_value(original) {
        return Err("evidence withheld by credential screening");
    }
    for dir in [root.to_owned(), root.join(session_id)] {
        match tokio::fs::symlink_metadata(dir).await {
            Ok(metadata) if metadata.is_dir() && !metadata.is_symlink() => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err("evidence directory unavailable"),
        }
    }
    let session_dir = root.join(session_id);
    tokio::fs::create_dir_all(&session_dir)
        .await
        .map_err(|_| "evidence directory unavailable")?;
    let (file, pending) = tempfile::Builder::new()
        .prefix(STAGE_PREFIX)
        .suffix(STAGE_SUFFIX)
        .rand_bytes(STAGE_RANDOM_LEN)
        .tempfile_in(&session_dir)
        .map_err(|_| "evidence file unavailable")?
        .into_parts();
    let destination = pending.with_file_name(format!("{}.log", uuid::Uuid::new_v4()));
    let read_path = bamboo_config::paths::path_to_display_string(&destination);
    if destination.to_str().is_none()
        || !Path::new(&read_path).is_absolute()
        || read_path.chars().any(char::is_control)
        || contains_secret_like_value(&read_path)
    {
        return Err("evidence reference unavailable");
    }
    // Use the ordinary tee writer and flush before rechecking authority.
    complete_tee_write(
        tokio::fs::File::from_std(file),
        pending.to_path_buf(),
        original,
    )
    .await
    .map_err(|_| "evidence write failed")?;
    Ok(StagedProjection {
        pending,
        destination,
        read_path,
    })
}

/// A Read hint describes screened output, not recovery of secret bytes.
pub(crate) async fn tee_save_if_needed(
    session_id: &str,
    full_output: &str,
    compressed_output: &str,
) -> Option<String> {
    tee_save_if_needed_in(
        &bamboo_dir().join("tee"),
        session_id,
        full_output,
        compressed_output,
        retention_from_days(std::env::var(RETENTION_ENV).ok().as_deref()),
    )
    .await
}

async fn tee_save_if_needed_in(
    root: &Path,
    session_id: &str,
    full_output: &str,
    compressed_output: &str,
    retention: Duration,
) -> Option<String> {
    if full_output.len().saturating_sub(compressed_output.len()) < MIN_SAVINGS_BYTES {
        return None;
    }
    let redacted = contains_secret_like_value(full_output);
    let stored_output = if redacted {
        REDACTED_OUTPUT
    } else {
        full_output
    };
    match tee_save(root, session_id, stored_output).await {
        Ok(path) => {
            schedule_cleanup(root, retention);
            let display_path = bamboo_config::paths::path_to_display_string(&path);
            let tokens =
                bamboo_compression::TiktokenTokenCounter::default().count_text(stored_output);
            let token_display = if tokens >= 1000 {
                format!("{:.1}K", tokens as f64 / 1000.0)
            } else {
                tokens.to_string()
            };
            let screening = if redacted {
                "credential-like output was omitted"
            } else {
                "no credential-like content detected"
            };
            Some(format!(
                "[secret-screened output saved: {} ({} bytes, ~{} tokens; {}). Use Read tool to inspect details. Retention: {} days; expired files are removed on a later tee write.]",
                display_path, stored_output.len(), token_display, screening,
                retention.as_secs() / SECONDS_PER_DAY,
            ))
        }
        Err(error) => {
            tracing::warn!(error_kind = ?error.kind(), "Failed to tee-save output");
            None
        }
    }
}

async fn tee_save(root: &Path, session_id: &str, output: &str) -> std::io::Result<PathBuf> {
    let session_dir = root.join(session_id);
    tokio::fs::create_dir_all(&session_dir).await?;
    let filename = format!(
        "{}_{}.log",
        chrono::Utc::now().format("%Y%m%d_%H%M%S"),
        uuid::Uuid::new_v4()
    );
    let path = session_dir.join(filename);
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let file = options.open(&path).await?;
    complete_tee_write(file, path, output).await
}

async fn complete_tee_write(
    mut file: tokio::fs::File,
    path: PathBuf,
    output: &str,
) -> std::io::Result<PathBuf> {
    file.write_all(output.as_bytes()).await?;
    // Tokio may accept bytes before its blocking write completes. Wait before
    // publishing a path that another file handle must be able to read.
    file.flush().await?;
    Ok(path)
}

fn retention_from_days(value: Option<&str>) -> Duration {
    let seconds = value
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|days| *days > 0)
        .and_then(|days| days.checked_mul(SECONDS_PER_DAY))
        .unwrap_or(DEFAULT_RETENTION_DAYS * SECONDS_PER_DAY);
    Duration::from_secs(seconds)
}

fn cleanup_due(last: Option<Instant>, now: Instant) -> bool {
    last.is_none_or(|last| now.saturating_duration_since(last) >= CLEANUP_INTERVAL)
}

fn schedule_cleanup(root: &Path, retention: Duration) {
    let now = Instant::now();
    let mut last = LAST_CLEANUP.lock().expect("tee cleanup timer lock");
    if !cleanup_due(*last, now) {
        return;
    }
    *last = Some(now);
    drop(last);
    spawn_cleanup(root, retention);
}

fn spawn_cleanup(root: &Path, retention: Duration) {
    let root = root.to_path_buf();
    let cleanup = async move {
        if let Err(error) = cleanup_expired(&root, retention, SystemTime::now()).await {
            tracing::warn!(error_kind = ?error.kind(), "Could not clean expired tee output");
        }
    };
    if let Some(scope) = bamboo_tools::LocalTaskResources::current() {
        // The execution domain joins actual filesystem cleanup. Dropping the
        // receiver cannot cancel it midway through a blocking remove operation.
        if let Err(error) = scope.spawn_owned(cleanup) {
            tracing::warn!(error_kind = ?error.kind(), "Local tee cleanup admission closed");
        }
    } else {
        tokio::spawn(cleanup);
    }
}

/// Stream only the tee root's immediate Session directories. Skip symlinks and
/// unrelated entries; old command-derived names may contain secrets, so never log them.
async fn cleanup_expired(
    root: &Path,
    retention: Duration,
    now: SystemTime,
) -> std::io::Result<usize> {
    match tokio::fs::symlink_metadata(root).await {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
        Ok(_) => return Ok(0),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    }
    let mut removed = 0;
    let mut sessions = tokio::fs::read_dir(root).await?;
    while let Some(session) = sessions.next_entry().await? {
        if !session.file_type().await?.is_dir() {
            continue;
        }
        let mut files = tokio::fs::read_dir(session.path()).await?;
        while let Some(file) = files.next_entry().await? {
            // A process crash can bypass TempPath's destructor. Only admit
            // the exact reserved stage shape alongside ordinary tee logs.
            if (file
                .path()
                .extension()
                .is_none_or(|extension| extension != "log")
                && !is_projection_stage(&file.file_name()))
                || !file.file_type().await?.is_file()
            {
                continue;
            }
            let metadata = match tokio::fs::symlink_metadata(file.path()).await {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if !metadata.is_file() || metadata.file_type().is_symlink() {
                continue;
            }
            let expired = metadata
                .modified()
                .ok()
                .and_then(|modified| now.duration_since(modified).ok())
                .is_some_and(|age| age >= retention);
            if expired {
                match tokio::fs::remove_file(file.path()).await {
                    Ok(()) => removed += 1,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{poll_fn, Future};
    use std::task::Poll;

    struct ReleaseBlockedWorker(Option<std::sync::mpsc::Sender<()>>);

    impl ReleaseBlockedWorker {
        fn release(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    impl Drop for ReleaseBlockedWorker {
        fn drop(&mut self) {
            self.release();
        }
    }

    #[test]
    fn recovery_path_waits_for_real_file_write_completion() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("pending.log");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let mut release = ReleaseBlockedWorker(Some(release_tx));
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv();
            });
            started_rx.await.unwrap();

            let output = "complete ordinary output\nwith a second line\n";
            let mut write = Box::pin(complete_tee_write(
                tokio::fs::File::from_std(file),
                path.clone(),
                output,
            ));
            let first_poll = poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx))).await;
            let bytes_before_release = std::fs::read(&path);

            // Drain the blocker before assertions, including when the old code
            // incorrectly publishes a path. The guard also releases on panic.
            release.release();
            blocker.await.unwrap();
            assert!(
                first_poll.is_pending(),
                "a recovery path must wait for the queued file write"
            );
            assert!(bytes_before_release.unwrap().is_empty());
            let saved_path = write.await.unwrap();
            assert_eq!(saved_path, path);
            assert_eq!(std::fs::read_to_string(saved_path).unwrap(), output);
        });
    }

    #[tokio::test]
    async fn failed_file_write_completion_does_not_publish_recovery_path() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("readonly.log");
        std::fs::write(&path, "existing bytes").unwrap();
        let file = tokio::fs::File::from_std(std::fs::File::open(&path).unwrap());
        let result = complete_tee_write(file, path.clone(), "replacement bytes").await;
        assert!(result.is_err(), "failed completion must not publish a path");
        assert_eq!(std::fs::read_to_string(path).unwrap(), "existing bytes");
    }

    fn default_retention() -> Duration {
        retention_from_days(None)
    }

    #[test]
    fn retention_accepts_positive_days_and_defaults_for_invalid_values() {
        assert_eq!(
            retention_from_days(Some("7")),
            Duration::from_secs(7 * SECONDS_PER_DAY)
        );
        for value in [
            None,
            Some("0"),
            Some("-1"),
            Some("invalid"),
            Some("18446744073709551615"),
        ] {
            assert_eq!(
                retention_from_days(value),
                Duration::from_secs(30 * SECONDS_PER_DAY)
            );
        }
    }

    #[test]
    fn cleanup_is_due_initially_and_then_hourly() {
        let now = Instant::now();
        assert!(cleanup_due(None, now));
        assert!(!cleanup_due(Some(now), now + Duration::from_secs(3599)));
        assert!(cleanup_due(Some(now), now + CLEANUP_INTERVAL));
    }

    #[tokio::test]
    async fn small_savings_do_not_create_tee_files() {
        let root = tempfile::tempdir().unwrap();
        let note = tee_save_if_needed_in(
            root.path(),
            "small",
            "short output",
            "short out",
            default_retention(),
        )
        .await;
        assert!(note.is_none());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn screened_output_is_readable_and_preserves_contacts_and_newlines() {
        let root = tempfile::tempdir().unwrap();
        let full = format!(
            "Contact: alice@example.com +86 13800138000\n{}\n",
            "ordinary build output\n".repeat(50)
        );
        let note = tee_save_if_needed_in(
            root.path(),
            "readable",
            &full,
            "summary",
            default_retention(),
        )
        .await
        .unwrap();
        let path = std::fs::read_dir(root.path().join("readable"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), full);
        assert!(note.contains(&bamboo_config::paths::path_to_display_string(&path)));
        assert!(note.contains("Use Read tool"));
        assert!(note.contains("30 days"));
        assert!(note.contains("no credential-like content detected"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[tokio::test]
    async fn credential_items_are_omitted_before_writing() {
        let root = tempfile::tempdir().unwrap();
        for (index, source) in [
            "api_token: synthetic-credential-value",
            "Authorization: Bearer synthetic-credential-value",
            "sk-proj-syntheticcredentialabcdefghijkl",
            "-----BEGIN PRIVATE KEY-----\nsynthetic-private-material\n-----END PRIVATE KEY-----",
        ]
        .iter()
        .enumerate()
        {
            let session = format!("secret-{index}");
            let full = format!("{}\n{source}", "ordinary output\n".repeat(50));
            let note =
                tee_save_if_needed_in(root.path(), &session, &full, "summary", default_retention())
                    .await
                    .unwrap();
            let path = std::fs::read_dir(root.path().join(session))
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            assert_eq!(
                tokio::fs::read_to_string(&path).await.unwrap(),
                REDACTED_OUTPUT
            );
            assert!(note.contains("credential-like output was omitted"));
            assert!(!path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains("credential"));
        }
    }

    #[tokio::test]
    async fn concurrent_writes_have_generated_distinct_names() {
        let root = tempfile::tempdir().unwrap();
        let (first, second) = tokio::join!(
            tee_save(root.path(), "same", "first output"),
            tee_save(root.path(), "same", "second output")
        );
        let first = first.unwrap();
        let second = second.unwrap();
        assert_ne!(first, second);
        assert_eq!(
            tokio::fs::read_to_string(first).await.unwrap(),
            "first output"
        );
        assert_eq!(
            tokio::fs::read_to_string(second).await.unwrap(),
            "second output"
        );
    }

    fn write_at(path: &Path, time: SystemTime) {
        let file = std::fs::File::create(path).unwrap();
        file.set_times(std::fs::FileTimes::new().set_modified(time))
            .unwrap();
    }

    #[tokio::test]
    async fn local_scope_drains_tee_cleanup_before_stop() {
        let root = tempfile::tempdir().unwrap();
        let session = root.path().join("local-session");
        std::fs::create_dir(&session).unwrap();
        let old = SystemTime::now() - default_retention() - Duration::from_secs(1);
        let expired = session.join("expired.log");
        write_at(&expired, old);
        let scope =
            bamboo_tools::LocalTaskResources::new("local-session", "run", chrono::Utc::now());
        scope
            .scope(async {
                spawn_cleanup(root.path(), default_retention());
            })
            .await;
        scope.close_and_drain().await.unwrap();
        assert!(!expired.exists());
    }

    #[tokio::test]
    async fn mcp_projection_cleanup_expires_only_reserved_staging_files() {
        let root = tempfile::tempdir().unwrap();
        let staged = stage_projection(root.path(), "session", "{}")
            .await
            .unwrap();
        let session = root.path().join("session");
        let abandoned = staged.pending.keep().unwrap();
        let now = SystemTime::now();
        let retention = default_retention();
        let old = now - retention - Duration::from_secs(1);
        write_at(&abandoned, old);
        let fresh = stage_projection(root.path(), "session", "{}")
            .await
            .unwrap();
        let unrelated = [
            ".tmp1234",
            ".mcp-read-x.pending",
            ".mcp-read-0123456789abcdef.txt",
            ".mcp-read-123456789abcdef!.pending",
            "another-0123456789abcdef.pending",
        ];
        for name in unrelated {
            write_at(&session.join(name), old);
        }
        assert_eq!(
            cleanup_expired(root.path(), retention, now).await.unwrap(),
            1
        );
        assert!(!abandoned.exists());
        assert!(fresh.pending.exists());
        for name in unrelated {
            assert!(session.join(name).exists());
        }
    }

    #[tokio::test]
    async fn cleanup_removes_expired_logs_and_preserves_fresh_and_unrelated_entries() {
        let root = tempfile::tempdir().unwrap();
        let session = root.path().join("session");
        std::fs::create_dir(&session).unwrap();
        let now = SystemTime::now();
        let retention = default_retention();
        let old = now - retention - Duration::from_secs(1);
        write_at(&session.join("expired.log"), old);
        write_at(&session.join("fresh.log"), now);
        write_at(&session.join("unrelated.txt"), old);
        write_at(&root.path().join("root.log"), old);
        std::fs::create_dir(session.join("nested")).unwrap();
        write_at(&session.join("nested/untouched.log"), old);
        assert_eq!(
            cleanup_expired(root.path(), retention, now).await.unwrap(),
            1
        );
        assert!(!session.join("expired.log").exists());
        assert!(session.join("fresh.log").exists());
        assert!(session.join("unrelated.txt").exists());
        assert!(root.path().join("root.log").exists());
        assert!(session.join("nested/untouched.log").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cleanup_does_not_follow_directory_or_file_symlinks() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let session = root.path().join("session");
        std::fs::create_dir(&session).unwrap();
        let now = SystemTime::now();
        write_at(
            &outside.path().join("outside.log"),
            now - default_retention() - Duration::from_secs(1),
        );
        symlink(outside.path(), root.path().join("linked-session")).unwrap();
        symlink(
            outside.path().join("outside.log"),
            session.join("linked.log"),
        )
        .unwrap();
        assert_eq!(
            cleanup_expired(root.path(), default_retention(), now)
                .await
                .unwrap(),
            0
        );
        assert!(outside.path().join("outside.log").exists());
        assert!(std::fs::symlink_metadata(session.join("linked.log"))
            .unwrap()
            .file_type()
            .is_symlink());
    }
}
