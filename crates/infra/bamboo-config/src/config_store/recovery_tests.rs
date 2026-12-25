//! Exercise the shared section lock and disk format with real temp files.
use super::*;
use serde_json::{json, Value};
use tempfile::TempDir;

fn setup() -> (TempDir, AtomicJsonStore<Value>, Value) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("mcp.json");
    let store = AtomicJsonStore::new(&path, 1).editable();
    let current = json!({"extra":{"command":"fixture"}});
    std::fs::write(&path, current.to_string()).unwrap();
    editable::observe_bytes(&path, &std::fs::read(&path).unwrap(), 17).unwrap();
    std::fs::write(
        store.file.backup_path(0),
        json!({
            "schema_version":1, "revision":16, "data":{}
        })
        .to_string(),
    )
    .unwrap();
    (dir, store, current)
}

fn copies(dir: &TempDir) -> usize {
    std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains(".corrupt.")
        })
        .count()
}

#[test]
fn envelope_reader_cannot_fall_back_and_overwrite_an_observed_plain_section() {
    let (dir, store, current) = setup();
    let legacy = AtomicJsonStore::<Value>::new(store.path(), 1);
    let loaded = legacy.load().unwrap().unwrap();
    assert_eq!((loaded.revision, &loaded.data), (17, &current));
    assert!(!loaded.recovered_from_backup);
    assert!(legacy.commit(16, json!({}), |_| Ok(())).is_err());
    assert!(legacy.commit(17, json!({}), |_| Ok(())).is_err());
    assert!(legacy
        .commit_allowing_unversioned(17, json!({}), |_| Ok(()))
        .is_err());
    assert_eq!(copies(&dir), 0);
    assert_eq!(store.load().unwrap().unwrap().data, current);
}

#[test]
fn compatible_writer_cannot_reset_the_observed_revision_to_zero() {
    let (dir, store, current) = setup();
    let legacy = AtomicJsonStore::<Value>::new(store.path(), 1);
    let result = legacy.commit_allowing_unversioned(0, json!({}), |_| Ok(()));
    assert!(result.is_err(), "legacy write {result:?}");
    let stored = store.load().unwrap().unwrap();
    assert_eq!((stored.revision, stored.data), (17, current));
    assert_eq!(copies(&dir), 0);
}

#[test]
fn semantic_rejection_is_not_a_corrupt_json_backup_repair() {
    let (dir, store, current) = setup();
    let loaded = store.load_validated(|v| {
        if v == &current {
            Err("incompatible".into())
        } else {
            Ok(())
        }
    });
    assert!(loaded.is_err());
    assert_eq!(copies(&dir), 0);
    assert_eq!(store.load().unwrap().unwrap().data, current);
}

#[test]
fn concurrent_reloads_of_a_restored_section_keep_the_digest_and_notify_once_per_read() {
    let (dir, store, current) = setup();
    let path = store.path().to_owned();
    let live = LiveSection::open("mcp", store, Value::Null, |_| Ok(())).unwrap();
    let prior = std::fs::read(&path).unwrap();
    std::fs::write(&path, br#"{}"#).unwrap();
    assert!(matches!(
        live.reload(),
        ConfigSectionEvent::Changed { revision: 18, .. }
    ));
    std::fs::write(&path, &prior).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..20 {
            scope.spawn(|| {
                assert!(matches!(
                    live.reload(),
                    ConfigSectionEvent::Changed { revision: 19, .. }
                ))
            });
        }
    });
    assert_eq!(*live.snapshot().data, current);
    assert_eq!(std::fs::read(path).unwrap(), prior);
    assert_eq!(copies(&dir), 0);
}

#[test]
fn repair_after_syntax_damage_advances_past_the_plain_section_revision() {
    let (dir, store, _) = setup();
    // Several valid offline edits can separate the state from the last backup.
    editable::observe_bytes(store.path(), &std::fs::read(store.path()).unwrap(), 35).unwrap();
    std::fs::write(store.path(), b"{").unwrap();
    let recovered = store.load().unwrap().unwrap();
    assert!(recovered.recovered_from_backup);
    assert_eq!(copies(&dir), 1);
    let revision = store
        .commit(recovered.revision, recovered.data, |_| Ok(()))
        .unwrap();
    assert!(revision > 35, "repair reused revision {revision}");
    assert_eq!(copies(&dir), 1);
}
#[test]
fn recorded_revision_survives_missing_primary_on_cold_start() {
    let (dir, store, _) = setup();
    editable::observe_bytes(store.path(), &std::fs::read(store.path()).unwrap(), 35).unwrap();
    std::fs::remove_file(store.path()).unwrap();
    let section = LiveSection::open("mcp", store, json!({}), |_| Ok(())).unwrap();
    assert!(matches!(
        section.commit(0, json!({})).unwrap(),
        ConfigSectionEvent::Changed { revision: 36, .. }
    ));
    assert_eq!(copies(&dir), 0);
}

#[test]
fn strict_reader_does_not_recover_over_an_unmarked_plain_primary() {
    let (dir, store, current) = setup();
    std::fs::remove_file(editable::state_path(store.path())).unwrap();
    let legacy = AtomicJsonStore::<Value>::new(store.path(), 1);
    assert!(legacy.load().is_err());
    assert!(legacy.commit(16, json!({}), |_| Ok(())).is_err());
    assert_eq!(copies(&dir), 0);
    assert_eq!(store.load().unwrap().unwrap().data, current);
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<String>>);

impl tracing::Subscriber for Capture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().contains("config_store")
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut output = self.0.lock().unwrap();
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                output.push_str(&format!("{}={value:?} ", field.name()));
            },
        );
    }
}

#[test]
fn mcp_repair_logs_removal_without_disclosing_entries() {
    // Callsite registration is process-wide. A parallel reload can register
    // the reconciliation event with no subscriber before this test sees it.
    const CHILD: &str = "BAMBOO_CONFIG_RECOVERY_LOG_PROBE";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "config_store::recovery_tests::mcp_repair_logs_removal_without_disclosing_entries",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout).contains("audit probe passed"),
            "audit probe failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(capture.clone()).unwrap();
    let (dir, store, _) = setup();
    let path = store.path().to_owned();
    {
        let store = AtomicJsonStore::<crate::McpSection>::new(&path, 1).editable();
        let live =
            LiveSection::open("mcp", store, crate::McpSection::default(), |_| Ok(())).unwrap();
        assert_eq!(live.snapshot().data.0.servers[0].id, "extra");
        std::fs::write(&path, br#"{"extra":{"command":"private-command"}}"#).unwrap();
        assert!(matches!(
            live.reload(),
            ConfigSectionEvent::Changed { revision: 18, .. }
        ));
        std::fs::write(&path, b"{private-broken").unwrap();
        assert!(matches!(
            live.reload(),
            ConfigSectionEvent::Invalid { revision: 18, .. }
        ));
        assert_eq!(live.snapshot().data.0.servers.len(), 1);
        live.commit(18, crate::McpSection::default()).unwrap();
    }
    assert_eq!(copies(&dir), 1);
    let logs = capture.0.lock().unwrap();
    for expected in [
        "reconciled editable configuration",
        "mcp.json.corrupt.",
        "trigger=Syntax",
        "configuration repair committed",
        "removed_entries=1",
        "actor=",
        "old_digest=",
        "new_digest=",
    ] {
        assert!(logs.contains(expected), "missing {expected} in {logs}");
    }
    for private in ["private-command", "private-broken", "extra", "fixture"] {
        assert!(!logs.contains(private));
    }
    println!("audit probe passed");
}
