//! Advisory log deduplication only. Every new Host still checks the Session
//! and Actor before consulting this marker. It never grants or blocks a wake.

use super::NotificationRelayDeps;
use bamboo_storage::v2::TerminalRecoveryVersion;
use std::{
    fs::{self, File, OpenOptions},
    hash::{DefaultHasher, Hash, Hasher},
    io::{self, Read, Write},
    path::Path,
};

/// Keep only the latest reported version for this Session, outside its
/// authority files. A toolchain hash change can cause one fresh diagnostic.
pub(super) async fn report_block(
    notifications: Option<&NotificationRelayDeps>,
    home: &Path,
    target: &str,
    version: &TerminalRecoveryVersion,
    detail: &'static str,
    blocks_reservation: bool,
) {
    let mut fingerprint = DefaultHasher::new();
    (version, detail, blocks_reservation).hash(&mut fingerprint);
    let stamp = fingerprint.finish().to_le_bytes();
    let path = home
        .join("diagnostics")
        .join("terminal-recovery-v1")
        .join(bamboo_domain::sha256_hex(target.as_bytes()));
    let recorded = tokio::task::spawn_blocking(move || record(&path, &stamp)).await;
    let fresh = match recorded {
        Ok(Ok(false)) => return,
        Ok(Ok(true)) => true,
        _ => {
            tracing::warn!(session_id = %target, "Could not confirm terminal recovery diagnostic");
            false
        }
    };
    tracing::error!(session_id = %target, detail, blocks_reservation,
        "Session terminal reconciliation blocked until Session files change");
    // A failed marker must not cause a push notification on every restart.
    if let Some(relay) = notifications.filter(|_| fresh) {
        notify(relay, target).await;
    }
}

async fn notify(relay: &NotificationRelayDeps, target: &str) {
    // Respect failure preferences without claiming the run itself failed.
    let service = &relay.notification_service;
    if !service.preferences().on_run_failed {
        return;
    }
    if let Some(notice) = service.mint_custom(
        target,
        "Session recovery paused",
        "Bamboo could not verify the saved session. Keep its files intact and check the host log for the recovery error.",
        bamboo_notification::NotificationPriority::Normal,
    ) {
        relay.publish_notification(notice).await;
    }
}

struct MarkerLock(File);

impl Drop for MarkerLock {
    fn drop(&mut self) {
        // A concurrent fork can keep the open file description alive until
        // exec. Release our lock even on the identical-stamp early return.
        let _ = self.0.unlock();
    }
}

fn record(path: &Path, stamp: &[u8]) -> io::Result<bool> {
    let directory = path
        .parent()
        .ok_or_else(|| io::Error::other("missing diagnostic directory"))?;
    fs::create_dir_all(directory)?;
    // Neither startup nor the paced scan should queue behind a diagnostic.
    // Keep the lock on a stable sibling across atomic marker replacement.
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.with_extension("lock"))?;
    lock.try_lock().map_err(io::Error::other)?;
    let _owner = MarkerLock(lock);
    match fs::symlink_metadata(path) {
        Ok(meta) if !meta.is_file() => return Err(io::Error::other("invalid diagnostic file")),
        Ok(meta) if meta.len() == stamp.len() as u64 => {
            let mut previous = Vec::new();
            File::open(path)?
                .take(meta.len() + 1)
                .read_to_end(&mut previous)?;
            if previous == stamp {
                return Ok(false);
            }
        }
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    let mut pending = tempfile::NamedTempFile::new_in(directory)?;
    pending.write_all(stamp)?;
    pending.persist(path).map_err(|err| err.error)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn recovery_notice_respects_failure_preferences_and_never_ends_a_run() {
        use bamboo_agent_core::AgentEvent;
        use std::sync::Arc;
        use tokio::sync::{broadcast, RwLock};

        let home = tempfile::tempdir().unwrap();
        let service = Arc::new(bamboo_notification::NotificationService::new(
            home.path().join("prefs.json"),
        ));
        let mut config = bamboo_llm::Config::default();
        config.notifications.desktop.enabled = Some(false);
        assert!(crate::notify_sinks::attempted_channels(&config, false, "custom").is_empty());
        let (tx, mut rx) = broadcast::channel(4);
        let relay = NotificationRelayDeps {
            session_event_senders: Arc::new(RwLock::new([("root".into(), tx)].into())),
            notification_service: service.clone(),
            session_watchers: crate::app_state::watchers::SessionWatchers::new(),
            config: Arc::new(RwLock::new(config)),
        };
        for (enabled, on_run_failed) in [(false, true), (true, false), (true, true)] {
            service
                .set_preferences(bamboo_notification::NotificationPreferences {
                    enabled,
                    on_run_failed,
                    ..Default::default()
                })
                .unwrap();
            notify(&relay, "root").await;
            if enabled && on_run_failed {
                assert!(
                    matches!(rx.try_recv(), Ok(AgentEvent::Notification { session_id, title, .. })
                    if session_id == "root" && title == "Session recovery paused")
                );
            }
            assert!(matches!(
                rx.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
        }
    }

    #[test]
    fn busy_marker_does_not_consume_the_next_report() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("marker");
        let owner = File::create(path.with_extension("lock")).unwrap();
        owner.try_lock().unwrap();
        #[cfg(unix)]
        let _inherited = owner.try_clone().unwrap();
        let owner = MarkerLock(owner);
        assert!(record(&path, b"first").is_err());
        drop(owner);
        assert!(!path.exists());
        assert!(record(&path, b"first").unwrap());
        assert!(!record(&path, b"first").unwrap());
    }

    #[test]
    fn only_an_identical_report_is_suppressed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("marker");
        assert!(record(&path, b"first").unwrap());
        assert!(!record(&path, b"first").unwrap());
        assert!(record(&path, b"second").unwrap());
        std::fs::write(&path, b"").unwrap();
        assert!(record(&path, b"second").unwrap());
        let invalid = dir.path().join("invalid");
        fs::create_dir(&invalid).unwrap();
        assert!(record(&invalid, b"first").is_err());
    }
}
