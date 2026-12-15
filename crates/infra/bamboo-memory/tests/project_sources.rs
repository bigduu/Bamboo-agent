//! Independent plugin clients share a temporary root and verify content pins.
use bamboo_memory::memory_store::{
    DurableMemoryStatus, DurableMemoryType, MemoryRetrievalInput, MemoryScope, MemoryStore,
    ProjectMemoryRead, ProjectMemoryRef, MAX_MAX_CHARS,
};

#[tokio::test]
async fn project_source_versions_cross_plugin_clients_without_body_fallback() {
    let root = tempfile::tempdir().unwrap();
    let project: bamboo_domain::ProjectId = "source-fixture-project".parse().unwrap();
    let writer = MemoryStore::new(root.path()).for_project(&project);
    let doc = writer
        .write_memory(
            MemoryScope::Project,
            Some(project.as_str()),
            DurableMemoryType::Reference,
            "Work source boundary",
            "Canonical adopted source bytes.",
            &[],
            None,
            "fixture",
            false,
            None,
        )
        .await
        .unwrap();
    let pin = ProjectMemoryRef::from_document(&doc).unwrap();
    let facade = MemoryStore::new(root.path());
    let recalled = facade
        .query_project_sources_read_only(&project, "Work source boundary")
        .await
        .unwrap();
    assert_eq!(recalled.items[0].id, pin.memory_id());
    match facade
        .read_project_source_read_only(&project, pin.memory_id(), pin.content_version())
        .await
        .unwrap()
    {
        ProjectMemoryRead::VersionMatched {
            reference,
            content,
            confidence,
            ..
        } => {
            assert_eq!(reference, pin);
            assert_eq!(content, doc.body);
            assert_eq!(confidence, None);
        }
        other => panic!("unexpected plugin source resolution: {other:?}"),
    }
    let other: bamboo_domain::ProjectId = "foreign-source-project".parse().unwrap();
    assert!(matches!(
        facade
            .read_project_source_read_only(&other, pin.memory_id(), pin.content_version())
            .await
            .unwrap(),
        ProjectMemoryRead::Missing
    ));
    writer
        .merge_memory_with_retrieval(
            pin.memory_id(),
            Some(project.as_str()),
            "Current source bytes changed.",
            &[],
            &MemoryRetrievalInput::default(),
            None,
            "fixture",
            &[],
        )
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        facade
            .read_project_source_read_only(&project, pin.memory_id(), pin.content_version())
            .await
            .unwrap(),
        ProjectMemoryRead::VersionMismatch { .. }
    ));
    writer
        .archive_memory(
            pin.memory_id(),
            Some(project.as_str()),
            DurableMemoryStatus::Archived,
            Some("fixture retirement"),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        facade
            .read_project_source_read_only(&project, pin.memory_id(), pin.content_version())
            .await
            .unwrap(),
        ProjectMemoryRead::Inactive { .. }
    ));
}

#[tokio::test]
async fn cold_project_source_discovery_never_creates_the_native_root() {
    let root = tempfile::tempdir().unwrap();
    let missing = root.path().join("absent-jiandu");
    let facade = MemoryStore::new(&missing);
    let project: bamboo_domain::ProjectId = "cold-source-project".parse().unwrap();
    let error = facade
        .query_project_sources_read_only(&project, "source")
        .await
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert!(!missing.exists());
    assert!(facade
        .query_project_sources_read_only(&project, " ")
        .await
        .is_err());
    assert!(!missing.exists());
}

#[tokio::test]
async fn oversized_project_source_is_explicitly_non_content() {
    let root = tempfile::tempdir().unwrap();
    let project: bamboo_domain::ProjectId = "large-source-project".parse().unwrap();
    let writer = MemoryStore::new(root.path()).for_project(&project);
    let document = writer
        .write_memory(
            MemoryScope::Project,
            Some(project.as_str()),
            DurableMemoryType::Reference,
            "Oversized adopted source",
            &"界".repeat(MAX_MAX_CHARS + 1),
            &[],
            None,
            "fixture",
            false,
            None,
        )
        .await
        .unwrap();
    let pin = ProjectMemoryRef::from_document(&document).unwrap();
    assert_eq!(
        MemoryStore::new(root.path())
            .read_project_source_read_only(&project, pin.memory_id(), pin.content_version())
            .await
            .unwrap(),
        ProjectMemoryRead::OverBudget {
            required_chars: MAX_MAX_CHARS + 1,
            max_chars: MAX_MAX_CHARS,
        }
    );
}
