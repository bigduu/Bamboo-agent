//! Advisory log deduplication only. Every new Host still checks the Session
//! and Actor before consulting this marker. It never grants or blocks a wake.

use super::NotificationRelayDeps;
use bamboo_config::config_store::AtomicFileStore;
use bamboo_storage::v2::TerminalRecoveryVersion;
use sha2::{Digest, Sha256};
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    io,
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
        .join(hex::encode(Sha256::digest(target.as_bytes())));
    // A busy diagnostics lock must not stall the paced scan or Host startup.
    let write = tokio::task::spawn_blocking(move || record(&path, &stamp));
    let recorded = tokio::time::timeout(std::time::Duration::from_millis(250), write).await;
    let fresh = match recorded {
        Ok(Ok(Ok(false))) => return,
        Ok(Ok(Ok(true))) => true,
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

fn record(path: &Path, stamp: &[u8]) -> io::Result<bool> {
    let previous = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(err) => return Err(err),
    };
    if previous == stamp {
        return Ok(false);
    }
    let base = hex::encode(Sha256::digest(previous));
    if AtomicFileStore::new(path)
        .write_bytes_if_hash(&base, stamp)
        .map_err(io::Error::other)?
    {
        return Ok(true);
    }
    // Do not overwrite a concurrent Host's observation. Only suppress our
    // report if that Host recorded the very same evidence.
    Ok(std::fs::read(path)? != stamp)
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
    fn only_an_identical_report_is_suppressed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("marker");
        assert!(record(&path, b"first").unwrap());
        assert!(!record(&path, b"first").unwrap());
        assert!(record(&path, b"second").unwrap());
        std::fs::write(&path, b"").unwrap();
        assert!(record(&path, b"second").unwrap());
        assert!(record(dir.path(), b"first").is_err());
    }
}
