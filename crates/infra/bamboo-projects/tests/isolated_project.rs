#![cfg(any(unix, windows))]

use bamboo_projects::{ProjectStore, ProjectStoreError};

#[test]
fn isolated_project_reads_one_live_manifest_and_keeps_resources_private() {
    let home = tempfile::tempdir().unwrap();
    let settings = home.path().canonicalize().unwrap();
    let registry = ProjectStore::open(&settings).unwrap();
    let selected = registry.create("selected", None).unwrap();
    let other = registry.create("other", None).unwrap();
    let runtime = tempfile::tempdir().unwrap();
    let private = ProjectStore::open(runtime.path())
        .unwrap()
        .with_isolated_project(&settings, selected.id.clone())
        .unwrap();

    assert_eq!(private.list().unwrap(), [selected.clone()]);
    assert!(matches!(
        private.get(&other.id),
        Err(ProjectStoreError::NotFound(_))
    ));
    assert!(private.get_read_only(&other.id).is_err());
    assert!(!private.paths().manifest_path(&selected.id).exists());
    private.resource_summary(&selected.id).unwrap();
    let path = private.paths().settings_path(&selected.id);
    std::fs::write(path, b"{}").unwrap();
    assert!(!registry.paths().settings_path(&selected.id).exists());

    let archived = registry.archive(&selected.id, selected.revision).unwrap();
    assert_eq!(private.get(&selected.id).unwrap(), archived);
    assert!(ProjectStore::open(runtime.path())
        .unwrap()
        .with_isolated_project(&settings, selected.id)
        .is_err());
}
