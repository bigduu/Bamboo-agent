//! Exercise the shared section lock and disk format with real temp files.
use super::*;
use serde_json::{json, Value};
use tempfile::TempDir;

fn setup() -> (TempDir, AtomicJsonStore<Value>, Value) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("mcp.json");
    let store = AtomicJsonStore::new(&path, 1).editable();
    let current = json!({"mcpServers":{"extra":{"command":"fixture"}}});
    std::fs::write(&path, current.to_string()).unwrap();
    editable::observe_bytes(&path, &std::fs::read(&path).unwrap(), 17).unwrap();
    std::fs::write(
        store.file.backup_path(0),
        json!({
            "schema_version":1, "revision":16, "data":{"mcpServers":{}}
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
    let loaded = legacy.load();
    let rollback = legacy.commit(16, json!({"mcpServers":{}}), |_| Ok(()));
    assert!(
        loaded.is_err() && rollback.is_err(),
        "legacy read {loaded:?}, write {rollback:?}"
    );
    assert_eq!(copies(&dir), 0);
    assert_eq!(store.load().unwrap().unwrap().data, current);
}

#[test]
fn compatible_writer_cannot_reset_the_observed_revision_to_zero() {
    let (dir, store, current) = setup();
    let legacy = AtomicJsonStore::<Value>::new(store.path(), 1);
    let result = legacy.commit_allowing_unversioned(0, json!({"mcpServers":{}}), |_| Ok(()));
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
    std::fs::write(&path, br#"{"mcpServers":{}}"#).unwrap();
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
