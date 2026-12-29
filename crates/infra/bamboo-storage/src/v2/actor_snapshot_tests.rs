use super::*;
use bamboo_domain::{
    ActorActivation, ActorActivationClaim, ActorDirectoryPort, ActorLogicalState,
    ActorPlacementClass, ActorPlacementRef, ActorSnapshotError as Error, ActorSnapshotLimits,
    ActorSnapshotPort, ActorSnapshotPrincipal, PublicActorSubtreeSnapshot,
};
use std::os::unix::fs::symlink;

struct Fixture {
    _temp: tempfile::TempDir,
    home: PathBuf,
    store: Arc<SessionStoreV2>,
    root: Session,
}

impl Fixture {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        // macOS /var is a symlink; the configured capability root is canonical.
        let home = temp.path().canonicalize().unwrap();
        let store = Arc::new(SessionStoreV2::new(home.clone()).await.unwrap());
        let root = Session::new("snapshot-root", "model");
        store.save_session(&root).await.unwrap();
        Self {
            _temp: temp,
            home,
            store,
            root,
        }
    }
    async fn child(&self, id: &str, parent: &Session) -> Session {
        let child = Session::new_child_of(id, parent, "model", "Child");
        self.store.save_session(&child).await.unwrap();
        child
    }
    async fn snapshot(
        &self,
        subtree: &str,
        limits: ActorSnapshotLimits,
    ) -> Result<PublicActorSubtreeSnapshot, Error> {
        self.store
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                &self.root.id,
                subtree,
                limits,
            )
            .await
    }
    async fn activate(&self, id: &str) -> ActorActivation {
        let now = Utc::now();
        self.store
            .claim_activation(&ActorActivationClaim {
                actor_id: id.to_owned(),
                run_id: "PRIVATE-RUN".into(),
                lease_owner: "PRIVATE-HOST".into(),
                lease_expires_at: now + chrono::Duration::minutes(5),
                inbox_generation: 42,
                placement_ref: Some(ActorPlacementRef {
                    class: ActorPlacementClass::Docker,
                    lease_id: "PRIVATE-ENDPOINT-LEASE".into(),
                    slot_epoch: None,
                }),
                now,
            })
            .await
            .unwrap()
    }
    fn directory(&self, id: &str) -> PathBuf {
        if id == self.root.id {
            self.home.join("sessions").join(id)
        } else {
            self.home
                .join("sessions")
                .join(&self.root.id)
                .join("children")
                .join(id)
        }
    }
    async fn edit(&self, id: &str, file: &str, update: impl FnOnce(&mut serde_json::Value)) {
        let path = self.directory(id).join(file);
        let mut value = serde_json::from_slice(&fs::read(&path).await.unwrap()).unwrap();
        update(&mut value);
        let bytes = if file == "session.json" {
            // Intentionally changed authority still uses the host's coherent
            // frame; otherwise this would only test unsupported legacy encoding.
            compact_main::serialize_main(&serde_json::from_value::<Session>(value).unwrap())
                .unwrap()
        } else {
            serde_json::to_vec(&value).unwrap()
        };
        fs::write(path, bytes).await.unwrap();
    }
}

async fn host_v2(
    f: &Fixture,
    subtree: &str,
    limits: ActorSnapshotLimits,
) -> Result<bamboo_domain::PublicActorSubtreeSnapshotV2, Error> {
    f.store
        .actor_subtree_snapshot_v2(
            ActorSnapshotPrincipal::host_owner(),
            &f.root.id,
            subtree,
            limits,
        )
        .await
}

async fn check_runtime_source_limit_crossing(runtime_only: bool) {
    let f = Fixture::new().await;
    let cap = ActorSnapshotLimits::default().file_bytes;
    let mut root = f.root.clone();
    let mut oversized = false;
    for bytes in [
        cap - 64 * 1024,
        cap - 32 * 1024,
        cap + 64 * 1024,
        cap + 128 * 1024,
        cap - 64 * 1024,
    ] {
        let before = f.store.actor_tree_cursor(&root.id).await.unwrap().unwrap();
        root.metadata
            .insert("test-private-context".into(), "x".repeat(bytes));
        if runtime_only {
            f.store.save_runtime_state(&root).await.unwrap();
        } else {
            f.store.save_session(&root).await.unwrap();
        }
        let after = f.store.actor_tree_cursor(&root.id).await.unwrap().unwrap();
        let actual = std::fs::metadata(f.directory(&root.id).join(RUNTIME_SIDECAR_FILE))
            .unwrap()
            .len();
        let next_oversized = actual > cap as u64;
        eprintln!(
            "4495 private-only runtime_only={runtime_only} bytes={actual} before={} after={}",
            before.0, after.0
        );
        assert_eq!(root.metadata_version, 0);
        if oversized != next_oversized {
            assert_ne!(
                before, after,
                "runtime availability crossing must wake an existing tree subscriber"
            );
            assert!(after.1 > before.1);
        } else {
            assert_eq!(
                before, after,
                "private payload changes in the same availability class are not public tree events"
            );
        }
        oversized = next_oversized;
    }
}

#[tokio::test]
async fn full_save_runtime_source_limit_crossing_advances_only_availability_changes() {
    check_runtime_source_limit_crossing(false).await;
}

#[tokio::test]
async fn runtime_save_runtime_source_limit_crossing_advances_only_availability_changes() {
    check_runtime_source_limit_crossing(true).await;
}

#[tokio::test]
async fn task_only_runtime_source_limit_crossing_wakes_tree_subscribers() {
    let f = Fixture::new().await;
    let cap = ActorSnapshotLimits::default().file_bytes;
    let mut previous = f.root.clone();
    let mut cursor = f
        .store
        .actor_tree_cursor(&previous.id)
        .await
        .unwrap()
        .unwrap();
    for (version, size, changed) in [(1, cap, true), (2, cap + 512, false), (3, 16, true)] {
        let mut updated = previous.clone();
        updated.task_list = Some(super::tests::transaction_task_list(
            &previous.id,
            &"x".repeat(size),
        ));
        updated.set_task_list_version_meta(version.to_string());
        assert!(f
            .store
            .save_task_control_plane_if_matches(&previous, &updated)
            .await
            .unwrap());
        let length = fs::metadata(f.directory(&previous.id).join(RUNTIME_SIDECAR_FILE))
            .await
            .unwrap()
            .len();
        assert_eq!(length > cap as u64, size >= cap);
        let next = f
            .store
            .actor_tree_cursor(&previous.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.1 > cursor.1, changed, "Task version {version}");
        cursor = next;
        previous = updated;
    }
}

#[tokio::test]
async fn paired_task_runtime_source_limit_crossing_advances_root_cursor() {
    let f = Fixture::new().await;
    let (child, mut next_child, root, mut next_root) =
        super::tests::seed_runtime_task_transaction_pair(&f.store)
            .await
            .unwrap();
    let before = f.store.actor_tree_cursor(&root.id).await.unwrap().unwrap();
    let cap = ActorSnapshotLimits::default().file_bytes;
    next_root.task_list.as_mut().unwrap().title = "x".repeat(cap);
    next_child.task_list.clone_from(&next_root.task_list);
    assert!(f
        .store
        .save_task_control_planes_atomically(&child, &next_child, &root, &next_root)
        .await
        .unwrap());
    let after = f.store.actor_tree_cursor(&root.id).await.unwrap().unwrap();
    assert!(after.1 > before.1);
}

async fn oversized_runtime(f: &Fixture) {
    f.edit(&f.root.id, RUNTIME_SIDECAR_FILE, |value| {
        value["metadata"]["test-private-context"] =
            serde_json::json!("PRIVATE-UNREAD".repeat(180_000));
    })
    .await;
    assert!(
        std::fs::metadata(f.directory(&f.root.id).join(RUNTIME_SIDECAR_FILE))
            .unwrap()
            .len()
            > ActorSnapshotLimits::default().file_bytes as u64
    );
}

#[tokio::test]
async fn unavailable_runtime_is_host_v2_only_and_suppresses_descendant_runtime_claims() {
    let f = Fixture::new().await;
    let child = f.child("diagnostic-child", &f.root).await;
    let root_activation = f.activate(&f.root.id).await;
    let child_activation = f.activate(&child.id).await;
    for activation in [&root_activation, &child_activation] {
        f.store
            .start_activation(&activation.fence(), Utc::now())
            .await
            .unwrap();
    }
    let normal = host_v2(&f, &f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!(normal
        .nodes
        .iter()
        .all(|node| node.actor.activation.is_some()));
    assert!(normal
        .nodes
        .iter()
        .all(|node| node.runtime_unavailable.is_none()));
    oversized_runtime(&f).await;
    let before = durable_tree(&f.home);
    let observed = std::fs::metadata(f.directory(&f.root.id).join(RUNTIME_SIDECAR_FILE))
        .unwrap()
        .len();
    // A multi-MiB runtime body cannot have been read under this aggregate cap.
    let limits = ActorSnapshotLimits {
        aggregate_read_bytes: 64 * 1024,
        ..ActorSnapshotLimits::default()
    };
    for (subtree, count) in [(&f.root.id, 2), (&child.id, 1)] {
        let view = host_v2(&f, subtree, limits).await.unwrap();
        assert_eq!(view.nodes.len(), count);
        for node in &view.nodes {
            let unavailable = node.runtime_unavailable.as_ref().unwrap();
            assert_eq!(unavailable.source_actor_id, f.root.id);
            assert_eq!(unavailable.limit_bytes, limits.file_bytes);
            assert_eq!(unavailable.observed_bytes, observed);
            assert!(node.actor.logical_state.is_none());
            assert!(node.actor.activation.is_none());
            assert!(node.actor.placement_class.is_none());
            assert!(node.local_task.is_none());
        }
        assert!(!serde_json::to_string(&view).unwrap().contains("PRIVATE"));
        assert_eq!(
            f.snapshot(subtree, limits).await.unwrap_err(),
            Error::BudgetExceeded
        );
    }
    for activation in [&root_activation, &child_activation] {
        assert_eq!(
            f.store
                .actor_subtree_snapshot_v2(
                    ActorSnapshotPrincipal::live_actor(activation.fence()),
                    &f.root.id,
                    &activation.actor_id,
                    limits,
                )
                .await
                .unwrap_err(),
            Error::BudgetExceeded
        );
    }
    assert_eq!(
        f.store
            .actor_tree_cursor(&f.root.id)
            .await
            .unwrap()
            .map(|(cursor, _)| cursor),
        normal.stream_cursor,
    );
    assert_eq!(durable_tree(&f.home), before);
}

#[tokio::test]
async fn runtime_completeness_changes_identity_without_extending_the_frozen_v2_json_shape() {
    let f = Fixture::new().await;
    let complete = host_v2(&f, &f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    oversized_runtime(&f).await;
    let unavailable = host_v2(&f, &f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!(unavailable.nodes[0].runtime_unavailable.is_some());
    assert_ne!(complete.snapshot_id, unavailable.snapshot_id);
    let mut complete_wire = serde_json::to_value(&complete).unwrap();
    let mut unavailable_wire = serde_json::to_value(&unavailable).unwrap();
    complete_wire["snapshot_id"] = serde_json::Value::Null;
    unavailable_wire["snapshot_id"] = serde_json::Value::Null;
    assert_eq!(
        complete_wire, unavailable_wire,
        "existing strict v2 clients receive no additional JSON keys"
    );
    f.edit(&f.root.id, RUNTIME_SIDECAR_FILE, |value| {
        let grown = format!(
            "{}x",
            value["metadata"]["test-private-context"].as_str().unwrap()
        );
        value["metadata"]["test-private-context"] = serde_json::json!(grown);
    })
    .await;
    let grown = host_v2(&f, &f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_ne!(
        unavailable.snapshot_id, grown.snapshot_id,
        "changed completeness headers must not reuse a 304 identity"
    );
}

#[tokio::test]
async fn unavailable_runtime_does_not_hide_known_authority_corruption_or_other_budgets() {
    for damage in [
        "main_birth",
        "root_proof",
        "child_project",
        "revocation",
        "pending",
    ] {
        let f = Fixture::new().await;
        let child = f.child("diagnostic-invalid-child", &f.root).await;
        oversized_runtime(&f).await;
        assert!(host_v2(&f, &child.id, ActorSnapshotLimits::default())
            .await
            .is_ok());
        match damage {
            "main_birth" => {
                f.edit(&f.root.id, "session.json", |value| {
                    value["created_at"] =
                        serde_json::json!(f.root.created_at - chrono::Duration::seconds(1));
                })
                .await;
            }
            "root_proof" => {
                std::fs::write(
                    f.directory(&f.root.id)
                        .join(root_context::ROOT_TOOL_AUTHORITY_PROOF_FILE),
                    b"invalid proof",
                )
                .unwrap();
            }
            "child_project" => {
                f.edit(&child.id, RUNTIME_SIDECAR_FILE, |value| {
                    value["runtime_metadata"]["project_id"] = serde_json::json!("foreign-project");
                })
                .await;
            }
            "revocation" => {
                let home = f.home.join(".root-revocations");
                std::fs::create_dir_all(&home).unwrap();
                std::fs::write(
                    home.join(format!("{}.json", f.root.id)),
                    serde_json::to_vec(&serde_json::json!({
                        "version":1, "session_id":f.root.id, "revoked_through":f.root.created_at,
                    }))
                    .unwrap(),
                )
                .unwrap();
            }
            "pending" => {
                let home = f.home.join(RUNTIME_TASK_TRANSACTION_DIR);
                std::fs::create_dir_all(&home).unwrap();
                std::fs::write(home.join("pending.json"), b"pending").unwrap();
            }
            _ => unreachable!(),
        }
        let before = durable_tree(&f.home);
        assert!(
            host_v2(&f, &child.id, ActorSnapshotLimits::default())
                .await
                .is_err(),
            "{damage}"
        );
        assert_eq!(durable_tree(&f.home), before);
    }
    let f = Fixture::new().await;
    let child = f.child("diagnostic-budget-child", &f.root).await;
    oversized_runtime(&f).await;
    for limits in [
        ActorSnapshotLimits {
            nodes: 1,
            ..ActorSnapshotLimits::default()
        },
        ActorSnapshotLimits {
            file_reads: 1,
            ..ActorSnapshotLimits::default()
        },
        ActorSnapshotLimits {
            aggregate_read_bytes: 1,
            ..ActorSnapshotLimits::default()
        },
        ActorSnapshotLimits {
            response_bytes: 1,
            ..ActorSnapshotLimits::default()
        },
    ] {
        assert_eq!(
            host_v2(&f, &child.id, limits).await.unwrap_err(),
            Error::BudgetExceeded
        );
    }
    // Known malformed JSON is an error, not an unavailable-source fallback.
    std::fs::write(
        f.directory(&f.root.id).join(RUNTIME_SIDECAR_FILE),
        b"invalid",
    )
    .unwrap();
    assert_eq!(
        host_v2(&f, &child.id, ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::InconsistentAuthority
    );
}

/// Model/profile writes advance Session metadata without rewriting older Actor
/// rows. A Host owner's diagnostic view must keep topology without advertising
/// those older rows as current execution authority.
async fn advance_model_metadata(f: &Fixture) {
    for model in ["second-model", "third-model"] {
        let mut root = f.store.load_session(&f.root.id).await.unwrap().unwrap();
        root.model = model.into();
        root.metadata_version += 1;
        root.updated_at = Utc::now();
        f.store.save_session(&root).await.unwrap();
    }
}

#[tokio::test]
async fn historical_metadata_observations_keep_host_topology_without_runtime_claims() {
    for supervisor in [false, true] {
        let mut f = Fixture::new().await;
        if supervisor {
            let receipt = f
                .store
                .get_or_create_default_supervisor("model")
                .await
                .unwrap();
            f.root = f
                .store
                .load_session(&receipt.session_id)
                .await
                .unwrap()
                .unwrap();
        }
        // Include an initialized Root: both own and ancestor observations can
        // lag after a normal model write. Historical completed/cancelled Children
        // must not invalidate one another or the fresh sibling.
        f.store.ensure_actor(&f.root.id).await.unwrap();
        let mut recorded = std::collections::BTreeMap::new();
        for (id, outcome) in [
            (
                "historical-completed",
                bamboo_domain::ActorActivationFinish::Succeeded,
            ),
            (
                "historical-cancelled",
                bamboo_domain::ActorActivationFinish::Cancelled,
            ),
        ] {
            let child = f.child(id, &f.root).await;
            let activation = f.activate(&child.id).await;
            f.store
                .start_activation(&activation.fence(), Utc::now())
                .await
                .unwrap();
            f.store
                .finish_activation(&activation.fence(), Utc::now(), outcome)
                .await
                .unwrap();
            recorded.insert(child.id.clone(), title_row(&f, &child.id).await.revision);
        }
        let root_row_revision = title_row(&f, &f.root.id).await.revision;
        advance_model_metadata(&f).await;
        let latest = f.store.load_session(&f.root.id).await.unwrap().unwrap();
        let fresh = f.child("current-child", &latest).await;
        f.store.ensure_actor(&fresh.id).await.unwrap();
        let before = durable_tree(&f.home);
        let view = f
            .snapshot(&f.root.id, ActorSnapshotLimits::default())
            .await
            .expect("the Host owner can read historical topology after model metadata changes");
        assert_eq!(view.nodes.len(), 4);
        for node in &view.nodes {
            if node.actor_id == fresh.id {
                assert_eq!(node.logical_state, Some(ActorLogicalState::Cold));
                continue;
            }
            assert!(node.logical_state.is_none());
            assert!(node.activation.is_none());
            assert!(node.placement_class.is_none());
            assert_eq!(
                node.revision.actor_directory_revision,
                Some(if node.actor_id == f.root.id {
                    root_row_revision
                } else {
                    recorded[&node.actor_id]
                })
            );
            assert_eq!(
                node.revision.session_metadata_version,
                if node.actor_id == f.root.id {
                    latest.metadata_version
                } else {
                    0
                }
            );
        }
        let reopened = SessionStoreV2::new(f.home.clone()).await.unwrap();
        let restored = reopened
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                &f.root.id,
                &f.root.id,
                ActorSnapshotLimits::default(),
            )
            .await
            .unwrap();
        assert_eq!(view, restored);
        // This includes every Session, proof, Actor row, marker and tree cursor.
        assert_eq!(durable_tree(&f.home), before);
    }
}

#[tokio::test]
async fn historical_metadata_observations_keep_live_actor_principal_strict() {
    let f = Fixture::new().await;
    let child = f.child("historical-active-child", &f.root).await;
    let activation = f.activate(&child.id).await;
    advance_model_metadata(&f).await;
    let before = durable_tree(&f.home);
    assert_eq!(
        f.store
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::live_actor(activation.fence()),
                &f.root.id,
                &child.id,
                ActorSnapshotLimits::default(),
            )
            .await
            .unwrap_err(),
        Error::StaleAuthority
    );
    // A Host diagnostic result must not repair an execution capability.
    let view = f
        .snapshot(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!(view.nodes[0].logical_state.is_none());
    assert!(view.nodes[0].activation.is_none());
    assert!(f
        .store
        .validate_fence(&activation.fence(), Utc::now())
        .await
        .is_err());
    assert_eq!(durable_tree(&f.home), before);
}

#[tokio::test]
async fn historical_metadata_observations_reject_future_revision_or_changed_birth() {
    for damage in ["future", "birth", "project"] {
        let f = Fixture::new().await;
        let child = f.child("historical-invalid-child", &f.root).await;
        f.store.ensure_actor(&child.id).await.unwrap();
        advance_model_metadata(&f).await;
        f.edit(&child.id, "actor-authority.json", |value| match damage {
            "future" => value["actor"]["ancestor_observations"][0]["metadata_version"] = 3.into(),
            "birth" => {
                value["actor"]["ancestor_observations"][0]["session_created_at"] =
                    serde_json::json!(f.root.created_at - chrono::Duration::seconds(1))
            }
            _ => value["actor"]["project_id"] = "foreign-project".into(),
        })
        .await;
        let before = durable_tree(&f.home);
        assert!(
            f.snapshot(&f.root.id, ActorSnapshotLimits::default())
                .await
                .is_err(),
            "{damage}"
        );
        assert_eq!(durable_tree(&f.home), before, "{damage}");
    }
}

#[tokio::test]
async fn historical_metadata_observations_omit_v2_local_task_claims() {
    let f = Fixture::new().await;
    let mut child = f.child("historical-local-child", &f.root).await;
    let activation = f.activate_local(&child, chrono::Duration::minutes(5)).await;
    f.local_checkpoint(&mut child, &activation, "running").await;
    assert!(f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap()
        .nodes[0]
        .local_task
        .is_some());
    advance_model_metadata(&f).await;
    let before = durable_tree(&f.home);
    let view = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!(view.nodes[0].local_task.is_none());
    assert!(view.nodes[0].actor.activation.is_none());
    assert!(view.nodes[0].actor.logical_state.is_none());
    assert_eq!(view.refresh_after_ms, None);
    assert_eq!(
        f.store
            .actor_subtree_snapshot_v2(
                ActorSnapshotPrincipal::live_actor(activation.fence()),
                &f.root.id,
                &child.id,
                ActorSnapshotLimits::default(),
            )
            .await
            .unwrap_err(),
        Error::StaleAuthority
    );
    assert_eq!(durable_tree(&f.home), before);
}

#[tokio::test]
async fn title_save_keeps_initialized_child_ancestor_observation_coherent() {
    let f = Fixture::new().await;
    let child = f.child("title-child", &f.root).await;
    let before = f.store.ensure_actor(&child.id).await.unwrap();
    f.snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let mut renamed = f.store.load_session(&f.root.id).await.unwrap().unwrap();
    renamed.title = "Renamed root".into();
    renamed.title_generated = true;
    renamed.title_version += 1;
    renamed.metadata_version += 1;
    renamed.updated_at = Utc::now();
    f.store.save_manual_title(&renamed).await.unwrap();
    let after: bamboo_domain::ActorDirectoryEntry = serde_json::from_slice(
        &fs::read(f.directory(&child.id).join("actor-authority.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(!f
        .directory(&f.root.id)
        .join("actor-authority.json")
        .exists());
    assert_eq!(
        after.actor.observed_metadata_version,
        child.metadata_version
    );
    eprintln!("title save Root uninitialized; canonical Root metadata {} -> {}; Child own metadata {}; Child ancestor observation {} -> {}",
        f.root.metadata_version, renamed.metadata_version, after.actor.observed_metadata_version,
        before.actor.ancestor_observations[0].metadata_version,
        after.actor.ancestor_observations[0].metadata_version);
    f.snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(
        after.actor.ancestor_observations[0].metadata_version,
        renamed.metadata_version
    );
}

fn rename_title(mut session: Session) -> Session {
    session.title = "A new title".into();
    session.title_generated = true;
    session.title_version += 1;
    session.metadata_version += 1;
    session.updated_at = Utc::now();
    session
}

fn change_presentation(mut session: Session, mutation: SessionPresentationMutation) -> Session {
    match mutation {
        SessionPresentationMutation::Title => rename_title(session),
        SessionPresentationMutation::Pinned => {
            session.pinned = !session.pinned;
            session.metadata_version += 1;
            session.updated_at = Utc::now();
            session
        }
        SessionPresentationMutation::Category => {
            session.metadata.insert(
                bamboo_domain::SESSION_CATEGORY_METADATA_KEY.into(),
                "Support".into(),
            );
            session.metadata_version += 1;
            session.updated_at = Utc::now();
            session
        }
    }
}

async fn title_row(f: &Fixture, id: &str) -> bamboo_domain::ActorDirectoryEntry {
    serde_json::from_slice(
        &fs::read(f.directory(id).join("actor-authority.json"))
            .await
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn title_observations_preserve_live_fences_and_unaffected_siblings() {
    presentation_observations_preserve_live_fences(SessionPresentationMutation::Title).await;
}

#[tokio::test]
async fn pinned_observations_preserve_live_fences_and_unaffected_siblings() {
    presentation_observations_preserve_live_fences(SessionPresentationMutation::Pinned).await;
}

async fn presentation_observations_preserve_live_fences(mutation: SessionPresentationMutation) {
    let f = Fixture::new().await;
    let parent = f.child("title-parent", &f.root).await;
    let leaf = f.child("title-leaf", &parent).await;
    let sibling = f.child("title-sibling", &f.root).await;
    f.store.ensure_actor(&f.root.id).await.unwrap();
    f.store.ensure_actor(&sibling.id).await.unwrap();
    let parent_activation = f.activate(&parent.id).await;
    let leaf_activation = f.activate(&leaf.id).await;
    let ids = [&f.root.id, &parent.id, &leaf.id, &sibling.id];
    let mut before = Vec::new();
    for id in ids {
        before.push(title_row(&f, id).await);
    }
    let renamed = change_presentation(
        f.store.load_session(&parent.id).await.unwrap().unwrap(),
        mutation,
    );
    f.store
        .save_presentation_metadata_committed(&renamed, mutation)
        .await
        .unwrap();
    for (index, id) in ids.into_iter().enumerate() {
        let actual = title_row(&f, id).await;
        let mut expected = before[index].clone();
        if *id == parent.id {
            expected.actor.observed_metadata_version = renamed.metadata_version;
            expected.revision += 1;
        } else if *id == leaf.id {
            expected.actor.ancestor_observations[0].metadata_version = renamed.metadata_version;
            expected.revision += 1;
        }
        assert_eq!(
            actual, expected,
            "only exact title observations may change for {id}"
        );
    }
    assert_eq!(
        title_row(&f, &parent.id).await.activation,
        Some(parent_activation)
    );
    assert_eq!(
        title_row(&f, &leaf.id).await.activation,
        Some(leaf_activation)
    );
    f.snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let before_noop = durable_tree(&f.home);
    f.store.validate_title_observations(&renamed).await.unwrap();
    assert_eq!(durable_tree(&f.home), before_noop);
}

#[tokio::test]
async fn title_observations_reject_preexisting_damage_without_publication() {
    presentation_observations_reject_preexisting_damage(SessionPresentationMutation::Title).await;
}

#[tokio::test]
async fn pinned_observations_reject_preexisting_damage_without_publication() {
    presentation_observations_reject_preexisting_damage(SessionPresentationMutation::Pinned).await;
}

async fn presentation_observations_reject_preexisting_damage(
    mutation: SessionPresentationMutation,
) {
    for damage in ["own", "ancestor", "birth", "project", "marker"] {
        let f = Fixture::new().await;
        let child = f.child("damaged-title-child", &f.root).await;
        f.store.ensure_actor(&f.root.id).await.unwrap();
        f.store.ensure_actor(&child.id).await.unwrap();
        if damage == "marker" {
            fs::remove_file(
                f.directory(&child.id)
                    .join("actor-authority.initialized.json"),
            )
            .await
            .unwrap();
        } else {
            f.edit(&child.id, "actor-authority.json", |v| match damage {
                "own" => v["actor"]["observed_metadata_version"] = 1.into(),
                "ancestor" => v["actor"]["ancestor_observations"][0]["metadata_version"] = 1.into(),
                "birth" => v["actor"]["session_created_at"] = serde_json::json!(Utc::now()),
                "project" => v["actor"]["project_id"] = "different-project".into(),
                _ => unreachable!(),
            })
            .await;
        }
        let current = f.store.load_session(&f.root.id).await.unwrap().unwrap();
        let before = durable_tree(&f.home);
        assert!(
            f.store.validate_title_observations(&current).await.is_err(),
            "no-op {damage}"
        );
        assert!(
            f.store
                .save_presentation_metadata_committed(
                    &change_presentation(current, mutation),
                    mutation
                )
                .await
                .is_err(),
            "rename {damage}"
        );
        assert_eq!(durable_tree(&f.home), before, "no mutation on {damage}");
        assert!(f
            .snapshot(&f.root.id, ActorSnapshotLimits::default())
            .await
            .is_err());
    }
}

#[tokio::test]
async fn title_observations_keep_counter_gaps_and_project_aba_fail_closed() {
    presentation_observations_reject_counter_gaps(SessionPresentationMutation::Title).await;
}

#[tokio::test]
async fn pinned_observations_keep_counter_gaps_and_project_aba_fail_closed() {
    presentation_observations_reject_counter_gaps(SessionPresentationMutation::Pinned).await;
}

async fn presentation_observations_reject_counter_gaps(mutation: SessionPresentationMutation) {
    for gap in [2, u64::MAX] {
        let f = Fixture::new().await;
        f.store.ensure_actor(&f.root.id).await.unwrap();
        let mut renamed = change_presentation(f.root.clone(), mutation);
        renamed.metadata_version = gap;
        let before = durable_tree(&f.home);
        assert!(f
            .store
            .save_presentation_metadata_committed(&renamed, mutation)
            .await
            .is_err());
        assert_eq!(durable_tree(&f.home), before);
    }
    let f = Fixture::new().await;
    f.activate(&f.root.id).await;
    // Two unseen metadata revisions may hide Project A→B→A. A title
    // operation must not bless that already-stale observation as harmless.
    let mut previous = f.store.load_session(&f.root.id).await.unwrap().unwrap();
    previous.metadata_version += 2;
    f.store.save_session(&previous).await.unwrap();
    let before = durable_tree(&f.home);
    assert!(f
        .store
        .save_presentation_metadata_committed(
            &change_presentation(previous.clone(), mutation),
            mutation
        )
        .await
        .is_err());
    assert!(f
        .store
        .validate_title_observations(&previous)
        .await
        .is_err());
    assert_eq!(durable_tree(&f.home), before);
    assert_eq!(
        f.store.ensure_actor(&f.root.id).await.unwrap_err(),
        bamboo_domain::ActorDirectoryError::ProjectTransitionBlocked
    );
}

#[tokio::test]
async fn presentation_commits_reject_unrelated_changes_without_publication() {
    for mutation in [
        SessionPresentationMutation::Title,
        SessionPresentationMutation::Pinned,
        SessionPresentationMutation::Category,
    ] {
        for changed in [
            "title-or-pinned",
            "transcript",
            "model",
            "metadata",
            "birth",
            "project",
        ] {
            let f = Fixture::new().await;
            f.store.ensure_actor(&f.root.id).await.unwrap();
            let mut candidate = change_presentation(f.root.clone(), mutation);
            match changed {
                "title-or-pinned" => match mutation {
                    SessionPresentationMutation::Title => candidate.pinned = !candidate.pinned,
                    SessionPresentationMutation::Pinned => {
                        candidate.title = "unadmitted title".into()
                    }
                    SessionPresentationMutation::Category => candidate.pinned = !candidate.pinned,
                },
                "transcript" => candidate.add_message(Message::user("unadmitted input")),
                "model" => candidate.model = "unadmitted model".into(),
                "metadata" => {
                    candidate
                        .metadata
                        .insert("unadmitted".into(), "value".into());
                }
                "birth" => candidate.created_at += chrono::Duration::seconds(1),
                "project" => candidate.set_project_id_meta("unadmitted-project"),
                _ => unreachable!(),
            }
            let before = durable_tree(&f.home);
            assert!(
                f.store
                    .save_presentation_metadata_committed(&candidate, mutation)
                    .await
                    .is_err(),
                "{mutation:?}: {changed}"
            );
            assert_eq!(durable_tree(&f.home), before, "{mutation:?}: {changed}");
        }
    }
}

#[tokio::test]
async fn pin_retry_after_reopening_with_a_failed_search_rebuild() -> io::Result<()> {
    let f = Fixture::new().await;
    let mut cases = Vec::new();
    for id in ["first-pin", "second-pin"] {
        let mut root = Session::new(id, "model");
        root.add_message(bamboo_domain::Message::user("Retainedneedle"));
        f.store.save_session(&root).await?;
        f.store.flush_search_index().await;
        let marker = f
            .home
            .join("sessions")
            .join(id)
            .join(SEARCH_INDEX_REVISION_FILE);
        let backup = marker.with_extension("previous");
        let previous = fs::read(&marker).await?;
        fs::rename(&marker, &backup).await?;
        fs::create_dir(&marker).await?;
        let pin = SessionPresentationMutation::Pinned;
        let candidate = change_presentation(f.store.load_session(id).await?.unwrap(), pin);
        assert!(f
            .store
            .save_presentation_metadata_committed(&candidate, pin)
            .await
            .is_err());
        cases.push((id, marker, backup, previous));
    }
    let hits = f.store.search_index().search("Retainedneedle", 10).await?;
    assert_eq!(hits.len(), 2);
    assert!(hits.iter().all(|hit| !hit.pinned));
    drop(f.store);

    let store = SessionStoreV2::new(f.home.clone()).await?;
    assert!(store.rebuild_search_index().await.is_err());
    for (id, marker, backup, previous) in cases {
        let saved = store.load_session(id).await?.unwrap();
        assert!(saved.pinned && store.get_index_entry(id).await.unwrap().pinned);
        assert!(store.confirm_unchanged_pin(&saved).await.is_err(), "{id}");
        fs::remove_dir(&marker).await?;
        fs::rename(&backup, &marker).await?;
        store.confirm_unchanged_pin(&saved).await?;
        store.flush_search_index().await;
        let hits = store.search_index().search("Retainedneedle", 10).await?;
        assert!(hits.iter().any(|hit| hit.session_id == id && hit.pinned));
        let repaired = fs::read(&marker).await?;
        assert_ne!(repaired, previous);
        store.confirm_unchanged_pin(&saved).await?;
        assert_eq!(fs::read(&marker).await?, repaired);
        assert_eq!(store.load_session(id).await?.unwrap().metadata_version, 1);
    }
    Ok(())
}

#[tokio::test]
async fn pinned_observations_report_partial_io_and_reject_incomplete_noop() {
    use super::default_actor_context_tests::DefaultWriteHook;

    let f = Fixture::new().await;
    let before = f.store.ensure_actor(&f.root.id).await.unwrap();
    let next = change_presentation(f.root.clone(), SessionPresentationMutation::Pinned);
    let hook = DefaultWriteHook::install(
        &f.store,
        "actor-authority.json",
        DurableWritePhase::BeforeReplace,
        true,
    );
    hook.release();
    assert!(f
        .store
        .save_presentation_metadata_committed(&next, SessionPresentationMutation::Pinned,)
        .await
        .is_err());
    *f.store.default_write_hook.lock().unwrap() = None;
    let current = f.store.load_session(&f.root.id).await.unwrap().unwrap();
    assert!(current.pinned);
    assert_eq!(current.metadata_version, 1);
    assert_eq!(title_row(&f, &f.root.id).await, before);
    let durable = durable_tree(&f.home);
    assert!(f
        .store
        .validate_presentation_metadata_observations(&current)
        .await
        .is_err());
    assert!(f.store.confirm_unchanged_pin(&current).await.is_err());
    assert_eq!(durable_tree(&f.home), durable);
}

#[tokio::test]
async fn title_observations_preserve_absence_and_legacy_root_spelling() {
    let f = Fixture::new().await;
    f.store.validate_title_observations(&f.root).await.unwrap();
    let renamed = rename_title(f.root.clone());
    f.store.save_manual_title(&renamed).await.unwrap();
    assert!(!f
        .directory(&f.root.id)
        .join("actor-authority.json")
        .exists());
    assert!(!f
        .directory(&f.root.id)
        .join("actor-authority.initialized.json")
        .exists());
    for file in ["session.json", RUNTIME_SIDECAR_FILE] {
        f.edit(&f.root.id, file, |v| v["root_session_id"] = "".into())
            .await;
    }
    f.store.ensure_actor(&f.root.id).await.unwrap();
    let legacy = f.store.load_session(&f.root.id).await.unwrap().unwrap();
    assert!(legacy.root_session_id.is_empty());
    f.store.validate_title_observations(&legacy).await.unwrap();
    let mut next = rename_title(legacy);
    next.title = "Legacy renamed".into();
    f.store.save_manual_title(&next).await.unwrap();
    f.snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn title_observations_noop_reloads_instead_of_trusting_caller_snapshot() {
    let f = Fixture::new().await;
    f.store.ensure_actor(&f.root.id).await.unwrap();
    let old = f.store.load_session(&f.root.id).await.unwrap().unwrap();
    let next = rename_title(old.clone());
    f.store.save_manual_title(&next).await.unwrap();
    let before = durable_tree(&f.home);
    assert!(f.store.validate_title_observations(&old).await.is_err());
    f.store.validate_title_observations(&next).await.unwrap();
    assert_eq!(durable_tree(&f.home), before);
}

#[tokio::test]
async fn title_observations_report_partial_io_and_validate_noop_truthfully() {
    use super::default_actor_context_tests::DefaultWriteHook;
    for (file, phase, new_title_visible, consistent, snapshot_readable) in [
        (
            "actor-authority.json",
            DurableWritePhase::AfterReplace,
            true,
            false,
            true,
        ),
        (
            session_metadata::FILE_NAME,
            DurableWritePhase::BeforeReplace,
            false,
            true,
            true,
        ),
        (
            session_metadata::FILE_NAME,
            DurableWritePhase::AfterReplace,
            true,
            false,
            true,
        ),
        (
            SEARCH_INDEX_REVISION_FILE,
            DurableWritePhase::BeforeReplace,
            true,
            true,
            true,
        ),
    ] {
        let f = Fixture::new().await;
        let baseline = rename_title(f.root.clone());
        f.store.save_manual_title(&baseline).await.unwrap();
        let child = f.child("io-title-child", &baseline).await;
        f.store.ensure_actor(&f.root.id).await.unwrap();
        let activation = f.activate(&child.id).await;
        let child_row_before = title_row(&f, &child.id).await;
        let old = f.store.load_session(&f.root.id).await.unwrap().unwrap();
        let mut next = rename_title(old.clone());
        next.title = "Next requested title".into();
        let hook = DefaultWriteHook::install(&f.store, file, phase, true);
        hook.release();
        assert!(
            f.store.save_manual_title(&next).await.is_err(),
            "{file}: must report write failure"
        );
        let current = f.store.load_session(&f.root.id).await.unwrap().unwrap();
        assert_eq!(current.title == next.title, new_title_visible);
        let before_validation = durable_tree(&f.home);
        let validation = f.store.validate_title_observations(&current).await;
        let snapshot = f.snapshot(&f.root.id, ActorSnapshotLimits::default()).await;
        assert_eq!(validation.is_ok(), consistent, "no-op after {file}");
        assert_eq!(snapshot.is_ok(), snapshot_readable, "snapshot after {file}");
        if file == "actor-authority.json" {
            // Main/runtime and all Root proofs already committed before the
            // Actor refresh fault. The first (Root) row advanced; the Child
            // observation is still historical. That is enough for a Host
            // topology, never for reusing the Child's stale execution view.
            let view = snapshot.unwrap();
            assert_eq!(view.nodes.len(), 2);
            let root = view
                .nodes
                .iter()
                .find(|node| node.actor_id == f.root.id)
                .unwrap();
            assert_eq!(
                root.revision.session_metadata_version,
                next.metadata_version
            );
            assert_eq!(root.logical_state, Some(ActorLogicalState::Cold));
            let observed_child = view
                .nodes
                .iter()
                .find(|node| node.actor_id == child.id)
                .unwrap();
            assert_eq!(
                observed_child.parent_actor_id.as_deref(),
                Some(f.root.id.as_str())
            );
            assert_eq!(
                observed_child.revision.actor_directory_revision,
                Some(child_row_before.revision)
            );
            assert!(observed_child.logical_state.is_none());
            assert!(observed_child.activation.is_none());
            assert!(observed_child.placement_class.is_none());
            assert_eq!(
                f.store
                    .actor_subtree_snapshot(
                        ActorSnapshotPrincipal::live_actor(activation.fence()),
                        &f.root.id,
                        &child.id,
                        ActorSnapshotLimits::default(),
                    )
                    .await
                    .unwrap_err(),
                Error::StaleAuthority
            );
        }
        assert_eq!(durable_tree(&f.home), before_validation);
        if !consistent {
            // A same-title manual retry checks the validator above. Changing
            // back to the old title is also a fresh, rejected preflight.
            let mut retry = rename_title(current);
            retry.title = old.title.clone();
            assert!(f.store.save_manual_title(&retry).await.is_err());
            assert_eq!(durable_tree(&f.home), before_validation);
        }
    }
}

#[tokio::test]
async fn title_failed_refresh_cannot_hide_later_project_aba_from_live_fences() {
    use super::default_actor_context_tests::DefaultWriteHook;
    for initialize_root in [true, false] {
        let f = Fixture::new().await;
        let child = f.child("title-aba-child", &f.root).await;
        let mut fences = Vec::new();
        if initialize_root {
            fences.push(f.activate(&f.root.id).await.fence());
        }
        fences.push(f.activate(&child.id).await.fence());
        let next = rename_title(f.store.load_session(&f.root.id).await.unwrap().unwrap());
        let hook = DefaultWriteHook::install(
            &f.store,
            "actor-authority.json",
            DurableWritePhase::AfterReplace,
            true,
        );
        hook.release();
        assert!(f.store.save_manual_title(&next).await.is_err());
        let mut current = f.store.load_session(&f.root.id).await.unwrap().unwrap();
        for project in [Some("project-b"), None] {
            match project {
                Some(project) => current.set_project_id_meta(project),
                None => current.clear_project_id_meta(),
            }
            current.metadata_version += 1;
            f.store.save_runtime_state(&current).await.unwrap();
        }
        let before = durable_tree(&f.home);
        for fence in fences {
            assert_eq!(
                f.store
                    .validate_fence(&fence, Utc::now())
                    .await
                    .unwrap_err(),
                bamboo_domain::ActorDirectoryError::ProjectTransitionBlocked
            );
        }
        assert!(f.store.validate_title_observations(&current).await.is_err());
        assert_eq!(durable_tree(&f.home), before);
    }
}

#[tokio::test]
async fn title_commit_rejects_non_title_change_in_loaded_snapshot_window() {
    let f = Fixture::new().await;
    let child = f.child("title-concurrent-child", &f.root).await;
    f.store.ensure_actor(&child.id).await.unwrap();
    let old = f.store.load_session(&f.root.id).await.unwrap().unwrap();
    let mut concurrent = old.clone();
    concurrent.model = "new concurrent model".into();
    f.store.save_runtime_state(&concurrent).await.unwrap();
    let before = durable_tree(&f.home);
    assert!(f.store.save_manual_title(&rename_title(old)).await.is_err());
    assert_eq!(durable_tree(&f.home), before);
    assert_eq!(
        f.store
            .load_session(&f.root.id)
            .await
            .unwrap()
            .unwrap()
            .model,
        concurrent.model
    );
    f.snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn title_commit_rejects_equal_nonzero_version_from_another_title_writer() {
    let f = Fixture::new().await;
    f.store.ensure_actor(&f.root.id).await.unwrap();
    let old = f.store.load_session(&f.root.id).await.unwrap().unwrap();
    let mut committed = rename_title(old.clone());
    committed.title = "Other title writer".into();
    f.store.save_manual_title(&committed).await.unwrap();
    let before = durable_tree(&f.home);
    assert!(f.store.save_manual_title(&rename_title(old)).await.is_err());
    assert_eq!(durable_tree(&f.home), before);
    f.snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn title_commit_checks_newer_runtime_even_when_stale_main_matches() {
    use super::default_actor_context_tests::DefaultWriteHook;
    for changed_field in ["title", "pinned"] {
        let f = Fixture::new().await;
        let child = f.child("title-split-child", &f.root).await;
        let first = rename_title(child);
        f.store.save_manual_title(&first).await.unwrap();
        f.store.ensure_actor(&first.id).await.unwrap();
        let mut second = first.clone();
        second.metadata_version += 1;
        if changed_field == "title" {
            second.title = "Newer runtime title".into();
            second.title_version += 1;
        } else {
            second.pinned = true;
        }
        let hook = DefaultWriteHook::install(
            &f.store,
            "session.json",
            DurableWritePhase::BeforeReplace,
            true,
        );
        hook.release();
        // Generic saves still publish the two canonical files in order.
        // Interrupt that path to retain the newer runtime on disk.
        assert!(f.store.save_session(&second).await.is_err());
        let current = f.store.load_session(&first.id).await.unwrap().unwrap();
        assert_eq!(current.metadata_version, second.metadata_version);
        let before = durable_tree(&f.home);
        // This stale caller exactly matches Main, but must not roll newer
        // runtime back to its old observation and report false success.
        assert!(
            f.store.save_manual_title(&first).await.is_err(),
            "{changed_field}"
        );
        assert_eq!(durable_tree(&f.home), before);
        assert!(f.store.validate_title_observations(&current).await.is_err());
    }
}

#[tokio::test]
async fn title_manual_intent_does_not_reclassify_generic_full_frame_saves() {
    let f = Fixture::new().await;
    let child = f.child("resident-title-frame", &f.root).await;
    let row = f.store.ensure_actor(&child.id).await.unwrap();
    let mut frame = rename_title(child);
    frame.title_generated = false;
    frame
        .messages
        .push(bamboo_domain::Message::user("replacement assignment"));
    frame
        .metadata
        .insert("assignment_prompt".into(), "replacement assignment".into());
    let before = durable_tree(&f.home);
    assert!(f.store.save_manual_title(&frame).await.is_err());
    assert_eq!(durable_tree(&f.home), before);
    f.store.save_session(&frame).await.unwrap();
    let current = f.store.load_session(&frame.id).await.unwrap().unwrap();
    assert_eq!(current.title, frame.title);
    assert_eq!(
        current.messages.last().unwrap().content,
        "replacement assignment"
    );
    assert_eq!(title_row(&f, &frame.id).await, row);
}

#[tokio::test]
async fn complete_134_actor_tree_survives_restart_and_leaves_cold_authority_unknown() {
    let f = Fixture::new().await;
    let parent = f.child("nested-parent", &f.root).await;
    for n in 0..132 {
        f.child(
            &format!("node-{n:03}"),
            if n % 2 == 0 { &parent } else { &f.root },
        )
        .await;
    }
    let first = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(first.nodes.len(), 134);
    assert_eq!(first.schema_version, 1);
    assert!(first.stream_cursor.is_some());
    assert!(first.nodes.iter().all(|n| n.logical_state.is_none()
        && n.placement_class.is_none()
        && n.activation.is_none()
        && n.revision.actor_directory_revision.is_none()));
    let child = first
        .nodes
        .iter()
        .find(|n| n.actor_id == "node-000")
        .unwrap();
    assert_eq!(child.parent_actor_id.as_deref(), Some("nested-parent"));
    assert_eq!(child.root_actor_id, f.root.id);
    assert_eq!(child.depth, 2);
    assert!(!f
        .directory(&f.root.id)
        .join("actor-authority.json")
        .exists());
    assert!(!f
        .directory("node-000")
        .join("actor-authority.initialized.json")
        .exists());
    let reopened = SessionStoreV2::new(f.home.clone()).await.unwrap();
    let restarted = reopened
        .actor_subtree_snapshot(
            ActorSnapshotPrincipal::host_owner(),
            &f.root.id,
            &f.root.id,
            ActorSnapshotLimits::default(),
        )
        .await
        .unwrap();
    assert_eq!(first, restarted);
    assert_eq!(
        reopened
            .actor_tree_cursor(&f.root.id)
            .await
            .unwrap()
            .map(|v| v.0),
        first.stream_cursor
    );
    let selected = f
        .snapshot(&parent.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(selected.nodes.len(), 67);
    assert!(selected.nodes.iter().all(
        |n| n.actor_id == parent.id || n.parent_actor_id.as_deref() == Some(parent.id.as_str())
    ));
    let mut hooks = Vec::new();
    for node in &first.nodes {
        let mut session = f.store.load_session(&node.actor_id).await.unwrap().unwrap();
        add_private_history(&mut session);
        f.store.save_session(&session).await.unwrap();
        let path = f.directory(&node.actor_id).join("session.json");
        assert!(crate::v2::cold_main::read(&path).await.unwrap().len() > 512 * 1024);
        hooks.push(MainReadHook::install(&path, false));
    }
    let before = durable_tree(&f.home);
    let large = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(first.snapshot_id, large.snapshot_id);
    assert_eq!(first.nodes, large.nodes);
    assert_eq!(first.stream_cursor, large.stream_cursor);
    let selected_later = f
        .snapshot(&parent.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(selected.snapshot_id, selected_later.snapshot_id);
    assert_eq!(selected.nodes, selected_later.nodes);
    assert_eq!(large.stream_cursor, selected_later.stream_cursor);
    let reopened = SessionStoreV2::new(f.home.clone()).await.unwrap();
    assert_eq!(
        large,
        reopened
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                &f.root.id,
                &f.root.id,
                ActorSnapshotLimits::default(),
            )
            .await
            .unwrap()
    );
    for (node, hook) in first.nodes.iter().zip(&hooks) {
        let raw = std::fs::read(f.directory(&node.actor_id).join("session.json")).unwrap();
        let section = compact_main::section_length(&raw).unwrap();
        let trace = hook.traces();
        assert_eq!(trace.len(), 3);
        assert!(trace
            .iter()
            .all(|read| read.bytes == section && read.offset == section as u64));
    }
    assert_eq!(durable_tree(&f.home), before);
    assert!(!serde_json::to_string(&large).unwrap().contains("PRIVATE"));
}

#[tokio::test]
async fn live_actor_fence_authorizes_self_and_descendants_but_not_siblings_or_foreign_roots() {
    let f = Fixture::new().await;
    let parent = f.child("parent", &f.root).await;
    let child = f.child("child", &parent).await;
    let sibling = f.child("sibling", &f.root).await;
    let activation = f.activate(&parent.id).await;
    let read = |root: String, subtree: String, fence: bamboo_domain::ActorActivationFence| {
        let store = f.store.clone();
        async move {
            store
                .actor_subtree_snapshot(
                    ActorSnapshotPrincipal::live_actor(fence),
                    &root,
                    &subtree,
                    ActorSnapshotLimits::default(),
                )
                .await
        }
    };
    assert_eq!(
        read(f.root.id.clone(), parent.id.clone(), activation.fence())
            .await
            .unwrap()
            .nodes
            .len(),
        2
    );
    assert_eq!(
        read(f.root.id.clone(), child.id.clone(), activation.fence())
            .await
            .unwrap()
            .nodes
            .len(),
        1
    );
    for subtree in [&f.root.id, &sibling.id] {
        assert_eq!(
            read(f.root.id.clone(), subtree.clone(), activation.fence())
                .await
                .unwrap_err(),
            Error::UnauthorizedScope
        );
    }
    let foreign = Session::new("foreign-root", "model");
    f.store.save_session(&foreign).await.unwrap();
    // A foreign Root must be rejected before parsing even its corrupt body.
    fs::write(
        f.home.join("sessions/foreign-root/session.json"),
        b"PRIVATE invalid body",
    )
    .await
    .unwrap();
    assert_eq!(
        read(foreign.id.clone(), foreign.id.clone(), activation.fence())
            .await
            .unwrap_err(),
        Error::UnauthorizedScope
    );
    for component in 0..7 {
        let mut fence = activation.fence();
        match component {
            0 => fence.schema_version += 1,
            1 => fence.actor_id = sibling.id.clone(),
            2 => fence.activation_id.push('x'),
            3 => fence.attempt += 1,
            4 => fence.run_id.push('x'),
            5 => fence.lease_owner.push('x'),
            _ => fence.lease_epoch += 1,
        }
        assert_eq!(
            read(f.root.id.clone(), parent.id.clone(), fence)
                .await
                .unwrap_err(),
            Error::UnauthorizedScope
        );
    }
    f.edit(&parent.id, "actor-authority.json", |v| {
        v["activation"]["lease_expires_at"] =
            serde_json::json!(Utc::now() - chrono::Duration::seconds(1))
    })
    .await;
    assert_eq!(
        read(f.root.id.clone(), parent.id.clone(), activation.fence())
            .await
            .unwrap_err(),
        Error::UnauthorizedScope
    );
}

#[tokio::test]
async fn durable_lineage_rejects_foreign_parent_cycles_depth_and_cache_forgery() {
    let f = Fixture::new().await;
    let parent = f.child("parent", &f.root).await;
    f.child("child", &parent).await;
    // Rebuildable index cannot turn a foreign/sibling selector into authority.
    {
        let mut index = f.store.index.write().await;
        index.sessions.get_mut("child").unwrap().parent_session_id = Some("forged".into());
        index.sessions.get_mut("child").unwrap().root_session_id = "foreign".into();
    }
    let snapshot = f
        .snapshot("child", ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(snapshot.nodes[0].parent_actor_id.as_deref(), Some("parent"));
    for (parent, depth) in [("foreign", 2), ("child", 2), ("snapshot-root", 2)] {
        for file in ["session.json", "runtime.json"] {
            f.edit("child", file, |v| {
                v["parent_session_id"] = serde_json::json!(parent);
                v["spawn_depth"] = serde_json::json!(depth);
            })
            .await;
        }
        assert_eq!(
            f.snapshot(&f.root.id, ActorSnapshotLimits::default())
                .await
                .unwrap_err(),
            Error::InconsistentAuthority
        );
    }
}

#[tokio::test]
async fn changed_birth_stale_row_and_missing_marker_fail_without_repair() {
    let f = Fixture::new().await;
    let parent = f.child("parent", &f.root).await;
    f.child("child", &parent).await;
    f.store.ensure_actor("child").await.unwrap();
    // A coherent changed observed Main-frame/Runtime birth makes the
    // initialized actor's ancestor observation stale.
    let path = f.directory("parent").join("session.json");
    let mut main: Session = serde_json::from_slice(&fs::read(&path).await.unwrap()).unwrap();
    main.created_at = f.root.created_at;
    fs::write(path, compact_main::serialize_main(&main).unwrap())
        .await
        .unwrap();
    f.edit("parent", "runtime.json", |v| {
        v["created_at"] = serde_json::json!(f.root.created_at)
    })
    .await;
    assert_eq!(
        f.snapshot("child", ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::StaleAuthority
    );
    // A row cannot be recreated after losing its independent initialization marker.
    fs::remove_file(
        f.directory("child")
            .join("actor-authority.initialized.json"),
    )
    .await
    .unwrap();
    assert_eq!(
        f.snapshot("child", ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::InconsistentAuthority
    );
    assert!(!f
        .directory("child")
        .join("actor-authority.initialized.json")
        .exists());
}

#[tokio::test]
async fn host_inspector_validates_all_1024_nodes_even_for_a_single_child() {
    let f = Fixture::new().await;
    for n in 1..1024 {
        f.child(&format!("child-{n}"), &f.root).await;
    }
    let limits = ActorSnapshotLimits::host_inspector();
    let snapshot = host_v2(&f, &f.root.id, limits).await.unwrap();
    assert_eq!(snapshot.nodes.len(), 1024);
    let bytes = serde_json::to_vec(&snapshot).unwrap().len();
    assert!((256 * 1024 + 1..=1024 * 1024).contains(&bytes));
    let proof = f.snapshot("child-1", limits).await.unwrap();
    assert_eq!(proof.nodes.len(), 1);
    assert_eq!(proof.nodes[0].actor_id, "child-1");

    assert_eq!(
        host_v2(&f, "child-1", ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::BudgetExceeded
    );
    f.child("overflow", &f.root).await;
    assert_eq!(
        host_v2(&f, "child-1", limits).await.unwrap_err(),
        Error::BudgetExceeded
    );
    fs::remove_dir_all(f.directory("overflow")).await.unwrap();
    for file in ["session.json", "runtime.json"] {
        f.edit("child-1023", file, |v| {
            v["parent_session_id"] = serde_json::json!("foreign");
        })
        .await;
    }
    assert_eq!(
        host_v2(&f, "child-1", limits).await.unwrap_err(),
        Error::InconsistentAuthority
    );
}

#[tokio::test]
async fn inspector_limits_require_host_authority_and_reject_larger_budgets() {
    let f = Fixture::new().await;
    let child = f.child("child", &f.root).await;
    let activation = f.activate(&child.id).await;
    let limits = ActorSnapshotLimits::host_inspector();
    assert_eq!(
        f.store
            .actor_subtree_snapshot_v2(
                ActorSnapshotPrincipal::live_actor(activation.fence()),
                &f.root.id,
                &child.id,
                limits,
            )
            .await
            .unwrap_err(),
        Error::BudgetExceeded
    );
    for raised in [
        ActorSnapshotLimits {
            nodes: 1025,
            ..limits
        },
        ActorSnapshotLimits {
            file_reads: 8193,
            ..limits
        },
        ActorSnapshotLimits {
            aggregate_read_bytes: 64 * 1024 * 1024 + 1,
            ..limits
        },
        ActorSnapshotLimits {
            response_bytes: 1024 * 1024 + 1,
            ..limits
        },
    ] {
        assert_eq!(
            host_v2(&f, &child.id, raised).await.unwrap_err(),
            Error::BudgetExceeded
        );
    }
}

#[tokio::test]
async fn every_budget_rejects_the_whole_view_and_counts_non_candidate_entries() {
    let f = Fixture::new().await;
    f.child("child", &f.root).await;
    let default = ActorSnapshotLimits::default();
    for limits in [
        ActorSnapshotLimits {
            nodes: 1,
            ..default
        },
        ActorSnapshotLimits {
            file_reads: 1,
            ..default
        },
        ActorSnapshotLimits {
            file_bytes: 1,
            ..default
        },
        ActorSnapshotLimits {
            file_bytes: default.file_bytes + 1,
            ..default
        },
        ActorSnapshotLimits {
            aggregate_read_bytes: 1,
            ..default
        },
        ActorSnapshotLimits {
            response_bytes: 1,
            ..default
        },
        ActorSnapshotLimits {
            nodes: default.nodes + 1,
            ..default
        },
    ] {
        assert_eq!(
            f.snapshot(&f.root.id, limits).await.unwrap_err(),
            Error::BudgetExceeded
        );
    }
    let children = f.directory(&f.root.id).join("children");
    fs::write(children.join("junk-one"), b"not a candidate")
        .await
        .unwrap();
    fs::write(children.join("junk-two"), b"not a candidate")
        .await
        .unwrap();
    assert_eq!(
        f.snapshot(
            &f.root.id,
            ActorSnapshotLimits {
                directory_entries: 1,
                ..default
            }
        )
        .await
        .unwrap_err(),
        Error::BudgetExceeded
    );
}

#[tokio::test]
async fn pending_journals_are_unchanged_and_reader_waits_for_writer_transaction() {
    let f = Fixture::new().await;
    let guard = f
        .store
        .lock_runtime_task_transaction_shared()
        .await
        .unwrap();
    let store = f.store.clone();
    let root = f.root.id.clone();
    let mut read = tokio::spawn(async move {
        store
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                &root,
                &root,
                ActorSnapshotLimits::default(),
            )
            .await
    });
    assert!(tokio::time::timeout(Duration::from_millis(30), &mut read)
        .await
        .is_err());
    drop(guard);
    assert!(read.await.unwrap().is_ok());
    for name in [RUNTIME_TASK_TRANSACTION_DIR, SESSION_COPY_TRANSACTION_DIR] {
        let directory = f.home.join(name);
        fs::create_dir_all(&directory).await.unwrap();
        let journal = directory.join("pending.json");
        fs::write(&journal, b"PRIVATE journal incomplete")
            .await
            .unwrap();
        assert_eq!(
            f.snapshot(&f.root.id, ActorSnapshotLimits::default())
                .await
                .unwrap_err(),
            Error::PendingTransaction
        );
        assert_eq!(
            fs::read(&journal).await.unwrap(),
            b"PRIVATE journal incomplete"
        );
        fs::remove_file(journal).await.unwrap();
    }
}

#[tokio::test]
async fn whitelist_never_serializes_private_payload_or_synthesizes_health_queue_cursor() {
    let f = Fixture::new().await;
    let mut session = f.root.clone();
    session.title = "Public title".into();
    session
        .metadata
        .insert("responsibility".into(), "PRIVATE-PROFILE".into());
    session
        .metadata
        .insert("api_key".into(), "PRIVATE-CREDENTIAL".into());
    session.workspace = Some("/PRIVATE/ENV/PATH".into());
    session
        .messages
        .push(bamboo_domain::Message::user("PRIVATE-TRANSCRIPT"));
    f.store.save_session(&session).await.unwrap();
    let activation = f.activate(&f.root.id).await;
    let snapshot = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let json = serde_json::to_value(&snapshot).unwrap();
    let wire = json.to_string();
    assert!(!wire.contains("PRIVATE"));
    for key in [
        "queue",
        "health",
        "request",
        "wait",
        "global_revision",
        "lease",
        "run_id",
        "project_id",
        "checkpoint",
        "messages",
        "responsibility",
    ] {
        assert!(!wire.contains(key), "{key}");
    }
    assert!(json["stream_cursor"].as_str().is_some());
    assert_eq!(
        snapshot.nodes[0].logical_state,
        Some(ActorLogicalState::Active)
    );
    assert_eq!(
        snapshot.nodes[0].placement_class,
        Some(ActorPlacementClass::Docker)
    );
    assert_eq!(
        snapshot.nodes[0].activation.as_ref().unwrap().activation_id,
        activation.activation_id
    );
    assert!(snapshot.nodes[0].revision.actor_directory_revision.unwrap() > 0);
    assert_eq!(
        json["nodes"][0]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<HashSet<_>>(),
        [
            "actor_id",
            "parent_actor_id",
            "root_actor_id",
            "depth",
            "title",
            "role",
            "logical_state",
            "placement_class",
            "revision",
            "activation"
        ]
        .into_iter()
        .map(String::from)
        .collect()
    );
    for error in [
        Error::InvalidSelector,
        Error::StaleAuthority,
        Error::InconsistentAuthority,
        Error::StorageUnavailable,
    ] {
        assert!(!format!(
            "{error:?} {error} {}",
            serde_json::to_string(&error).unwrap()
        )
        .contains("PRIVATE"));
    }
}

#[tokio::test]
async fn actual_files_and_ancestors_reject_symlink_escape_and_directory_replacement_keeps_fd() {
    let f = Fixture::new().await;
    let root = f.directory(&f.root.id);
    let file = root.join("session.json");
    let outside = f.home.join("outside.json");
    fs::rename(&file, &outside).await.unwrap();
    symlink(&outside, &file).unwrap();
    assert_eq!(
        f.snapshot(&f.root.id, ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::InconsistentAuthority
    );
    fs::remove_file(&file).await.unwrap();
    fs::rename(&outside, &file).await.unwrap();
    let saved = f.home.join("saved-root");
    fs::rename(&root, &saved).await.unwrap();
    symlink(&saved, &root).unwrap();
    assert_eq!(
        f.snapshot(&f.root.id, ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::InconsistentAuthority
    );
    fs::remove_file(&root).await.unwrap();
    fs::rename(&saved, &root).await.unwrap();
    let directory = actor_snapshot_reader::Directory::open_absolute(&root).unwrap();
    fs::rename(&root, &saved).await.unwrap();
    fs::create_dir(&root).await.unwrap();
    fs::write(root.join("session.json"), b"PRIVATE replacement")
        .await
        .unwrap();
    let mut budget = actor_snapshot_reader::ReadBudget::new(ActorSnapshotLimits::default());
    let retained = directory
        .read("session.json", 512 * 1024, &mut budget)
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&retained).unwrap()["id"],
        f.root.id
    );
}

#[test]
fn actual_read_growth_is_capped_after_stat_and_fd_does_not_follow_replaced_filename() {
    use std::io::Write;
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("file");
    std::fs::write(&path, b"small").unwrap();
    let file = std::fs::File::open(&path).unwrap();
    assert_eq!(file.metadata().unwrap().len(), 5);
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&[b'x'; 100])
        .unwrap();
    let mut budget = actor_snapshot_reader::ReadBudget::new(ActorSnapshotLimits {
        aggregate_read_bytes: 8,
        ..ActorSnapshotLimits::default()
    });
    assert_eq!(
        actor_snapshot_reader::read_content(file, 8, &mut budget).unwrap_err(),
        Error::BudgetExceeded
    );
    let file = std::fs::File::open(&path).unwrap();
    std::fs::rename(&path, temp.path().join("original")).unwrap();
    let outside = temp.path().join("outside");
    std::fs::write(&outside, b"PRIVATE").unwrap();
    symlink(&outside, &path).unwrap();
    let mut budget = actor_snapshot_reader::ReadBudget::new(ActorSnapshotLimits::default());
    assert!(!actor_snapshot_reader::read_content(file, 200, &mut budget)
        .unwrap()
        .starts_with(b"PRIVATE"));
}

#[tokio::test]
async fn opaque_identity_changes_with_view_without_becoming_global_revision() {
    let f = Fixture::new().await;
    let first = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let mut root = f.root.clone();
    root.title = "Changed public title".into();
    root.metadata_version += 1;
    f.store.save_session(&root).await.unwrap();
    let next = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_ne!(first.snapshot_id, next.snapshot_id);
    assert_eq!(first.nodes[0].actor_id, next.nodes[0].actor_id);
    assert_eq!(
        next.nodes[0].revision.session_metadata_version,
        root.metadata_version
    );
    assert!(next.stream_cursor.is_some());
    assert_ne!(first.stream_cursor, next.stream_cursor);
}

#[tokio::test]
async fn legacy_missing_tree_marker_fails_closed_without_creating_one() {
    let f = Fixture::new().await;
    let marker = f.directory(&f.root.id).join(ACTOR_TREE_REVISION_FILE);
    fs::remove_file(&marker).await.unwrap();
    let snapshot = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(snapshot.stream_cursor, None);
    assert_eq!(f.store.actor_tree_cursor(&f.root.id).await.unwrap(), None);
    assert!(!marker.exists());
}

#[tokio::test]
async fn private_session_saves_and_noop_actor_reads_do_not_advance_tree_cursor() {
    let f = Fixture::new().await;
    let initial = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let mut root = f.root.clone();
    add_private_history(&mut root);
    f.store.save_session(&root).await.unwrap();
    root.updated_at = Utc::now();
    f.store.save_runtime_state(&root).await.unwrap();
    let after_private = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(after_private.stream_cursor, initial.stream_cursor);
    assert_eq!(after_private.snapshot_id, initial.snapshot_id);

    f.store.inspect_actor(&f.root.id).await.unwrap();
    let initialized = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_ne!(initialized.stream_cursor, initial.stream_cursor);
    f.store.inspect_actor(&f.root.id).await.unwrap();
    let no_op = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(no_op.stream_cursor, initialized.stream_cursor);
}

#[tokio::test]
async fn cancelled_child_writer_retains_root_lock_until_physical_commit() {
    use super::default_actor_context_tests::DefaultWriteHook;

    struct Release(Arc<DefaultWriteHook>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    let f = Fixture::new().await;
    let mut first = f.child("tree-first", &f.root).await;
    let mut second = f.child("tree-second", &f.root).await;
    let before = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    first.title = "first committed".into();
    first.metadata_version += 1;
    second.title = "second committed".into();
    second.metadata_version += 1;
    let other = Arc::new(SessionStoreV2::new(f.home.clone()).await.unwrap());
    let hook = DefaultWriteHook::install(
        &f.store,
        "session.json",
        DurableWritePhase::BeforeReplace,
        false,
    );
    let _release = Release(hook.clone());
    let first_write = tokio::spawn({
        let store = f.store.clone();
        async move { store.save_session(&first).await }
    });
    tokio::task::spawn_blocking({
        let hook = hook.clone();
        move || hook.wait()
    })
    .await
    .unwrap();
    first_write.abort();
    assert!(first_write.await.unwrap_err().is_cancelled());
    let second_write = tokio::spawn(async move { other.save_session(&second).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !second_write.is_finished(),
        "another Session under the same Root overtook an unfinished write"
    );
    hook.release();
    second_write.await.unwrap().unwrap();
    let after = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_ne!(before.stream_cursor, after.stream_cursor);
    assert_eq!(after.nodes.len(), 3);
    assert!(after
        .nodes
        .iter()
        .any(|node| node.title == "first committed"));
    assert!(after
        .nodes
        .iter()
        .any(|node| node.title == "second committed"));
    let marker: ActorTreeRevision = serde_json::from_slice(
        &fs::read(f.directory(&f.root.id).join(ACTOR_TREE_REVISION_FILE))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(marker.revision, 5); // Root + two creates + two updates.
}

#[tokio::test]
async fn main_runtime_project_and_authority_divergence_fail_closed() {
    let f = Fixture::new().await;
    f.child("child", &f.root).await;
    f.edit("child", "runtime.json", |v| {
        v["metadata"]["project_id"] = serde_json::json!("project-b");
        v["runtime_metadata"] = serde_json::json!({"project_id": "project-b"});
    })
    .await;
    assert_eq!(
        f.snapshot("child", ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::StaleAuthority
    );
    f.edit("child", "runtime.json", |v| {
        v["metadata"].as_object_mut().unwrap().remove("project_id");
        v["runtime_metadata"] = serde_json::Value::Null;
        v["authority_identity"] =
            serde_json::json!({"kind": "supervisor", "incarnation_id": Uuid::new_v4()});
    })
    .await;
    assert_eq!(
        f.snapshot("child", ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::StaleAuthority
    );
}

#[tokio::test]
async fn unavailable_root_proof_and_revoked_birth_do_not_return_cached_tree() {
    let f = Fixture::new().await;
    let proof = f.directory(&f.root.id).join("root-tool-authority.json");
    let bytes = fs::read(&proof).await.unwrap();
    fs::remove_file(&proof).await.unwrap();
    assert_eq!(
        f.snapshot(&f.root.id, ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::InconsistentAuthority
    );
    assert!(!proof.exists());
    fs::write(&proof, bytes).await.unwrap();
    let revocations = f.home.join(".root-revocations");
    fs::create_dir_all(&revocations).await.unwrap();
    fs::write(revocations.join(format!("{}.json", f.root.id)), serde_json::to_vec(&serde_json::json!({"version": 1, "session_id": f.root.id, "revoked_through": f.root.created_at})).unwrap()).await.unwrap();
    assert_eq!(
        f.snapshot(&f.root.id, ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::NotFound
    );
}

// Hooks are keyed by the opened inode, not a path check/reopen. Production has
// neither this registry nor the pause; every trace is from a real File read.
use std::io::Seek;
use std::os::unix::fs::MetadataExt;
use std::sync::{Condvar, Mutex as StdMutex, OnceLock, Weak};

#[derive(Debug, Clone)]
struct MainReadTrace {
    bytes: usize,
    offset: u64,
}
#[derive(Debug, Default)]
struct MainReadState {
    entered: bool,
    released: bool,
    trace: Vec<MainReadTrace>,
}
#[derive(Debug)]
pub(super) struct MainReadHook {
    pause: bool,
    state: StdMutex<MainReadState>,
    changed: Condvar,
}
type MainHooks = std::collections::HashMap<(u64, u64), Weak<MainReadHook>>;
static MAIN_HOOKS: OnceLock<StdMutex<MainHooks>> = OnceLock::new();
const MAIN_DEADLINE: Duration = Duration::from_secs(10);

pub(super) fn main_read_hook(file: &std::fs::File) -> Option<Arc<MainReadHook>> {
    let metadata = file.metadata().unwrap();
    MAIN_HOOKS
        .get()?
        .lock()
        .unwrap()
        .get(&(metadata.dev(), metadata.ino()))?
        .upgrade()
}
impl MainReadHook {
    fn install(path: &Path, pause: bool) -> Arc<Self> {
        let metadata = std::fs::metadata(path).unwrap();
        let hook = Arc::new(Self {
            pause,
            state: StdMutex::new(MainReadState::default()),
            changed: Condvar::new(),
        });
        MAIN_HOOKS
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .insert((metadata.dev(), metadata.ino()), Arc::downgrade(&hook));
        hook
    }
    pub(super) fn opened(&self) {
        let mut state = self.state.lock().unwrap();
        if state.entered {
            return;
        }
        state.entered = true;
        self.changed.notify_all();
        while self.pause && !state.released {
            state = self.changed.wait(state).unwrap();
        }
    }
    pub(super) fn finished(&self, file: &mut std::fs::File, bytes: usize) {
        self.state.lock().unwrap().trace.push(MainReadTrace {
            bytes,
            offset: file.stream_position().unwrap(),
        });
        self.changed.notify_all();
    }
    fn entered(&self) {
        let state = self.state.lock().unwrap();
        let (state, timed) = self
            .changed
            .wait_timeout_while(state, MAIN_DEADLINE, |s| !s.entered)
            .unwrap();
        assert!(
            state.entered && !timed.timed_out(),
            "read closure never opened Main FD"
        );
    }
    fn completed(&self) {
        let state = self.state.lock().unwrap();
        let (state, timed) = self
            .changed
            .wait_timeout_while(state, MAIN_DEADLINE, |s| s.trace.is_empty())
            .unwrap();
        assert!(
            !state.trace.is_empty() && !timed.timed_out(),
            "Main read never finished"
        );
    }
    fn release(&self) {
        self.state.lock().unwrap().released = true;
        self.changed.notify_all();
    }
    fn traces(&self) -> Vec<MainReadTrace> {
        self.state.lock().unwrap().trace.clone()
    }
}
struct ReleaseMain(Arc<MainReadHook>);
impl Drop for ReleaseMain {
    fn drop(&mut self) {
        self.0.release();
    }
}

fn durable_tree(home: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    use sha2::{Digest, Sha256};
    fn walk(dir: &Path, output: &mut std::collections::BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                output.insert(path.clone(), vec![]);
                walk(&path, output);
            } else {
                output.insert(
                    path.clone(),
                    Sha256::digest(std::fs::read(path).unwrap()).to_vec(),
                );
            }
        }
    }
    let mut output = Default::default();
    walk(&home.join("sessions"), &mut output);
    output
}

fn add_private_history(session: &mut Session) {
    use bamboo_domain::session::provider_transcript::{
        ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor, ProviderTranscriptItem,
        ProviderTranscriptOrigin,
    };
    let user = bamboo_domain::Message::user("PRIVATE-MESSAGE".repeat(22_000));
    let anchor = user.id.clone();
    session.messages.push(user);
    session.messages.push(bamboo_domain::Message::tool_result(
        "private-call",
        "PRIVATE-TOOL".repeat(16_000),
    ));
    let payloads = [
        (
            ProviderTranscriptAuthor::Model,
            serde_json::json!({"type":"tool_search_call","id":"private-search-call","execution":"server",
                "call_id":"private-search","status":"completed","arguments":{"query":"private-history"}}),
        ),
        (
            ProviderTranscriptAuthor::ToolResult,
            serde_json::json!({"type":"tool_search_output","id":"private-search-output","execution":"server",
                "call_id":"private-search","status":"completed","tools":[{"type":"function","name":"private_fixture_tool"}]}),
        ),
        (
            ProviderTranscriptAuthor::Model,
            serde_json::json!({"type":"message","id":"private-native","role":"assistant","status":"completed",
                "content":[{"type":"output_text","text":"PRIVATE-NATIVE".repeat(16_000),"annotations":[]}]}),
        ),
    ];
    let items = payloads
        .into_iter()
        .map(|(author, payload)| {
            ProviderTranscriptItem::try_from_payload(
                ProviderFamily::OpenAi,
                ProviderProtocol::OpenAiResponsesV1,
                ProviderTranscriptOrigin::Provider,
                author,
                payload,
            )
            .unwrap()
        })
        .collect();
    session
        .activate_provider_transcript_route(
            ProviderFamily::OpenAi,
            ProviderProtocol::OpenAiResponsesV1,
            &"a".repeat(64),
        )
        .unwrap();
    session
        .append_provider_transcript_group(&anchor, None, items)
        .unwrap();
}

#[tokio::test]
async fn compact_main_budget_counts_each_framing_byte_once_and_stops_at_section() {
    let f = Fixture::new().await;
    let path = f.directory(&f.root.id).join("session.json");
    let mut session = f.root.clone();
    add_private_history(&mut session);
    f.store.save_session(&session).await.unwrap();
    let raw = std::fs::read(&path).unwrap();
    let section = compact_main::section_length(&raw).unwrap();
    let hook = MainReadHook::install(&path, false);
    let dir = actor_snapshot_reader::Directory::open_absolute(&f.directory(&f.root.id)).unwrap();
    // Seed an actual ancillary debit; the Main section exactly fills the rest.
    std::fs::write(f.directory(&f.root.id).join("earlier"), b"paid").unwrap();
    let limits = ActorSnapshotLimits {
        aggregate_read_bytes: section + 4,
        file_bytes: section,
        ..ActorSnapshotLimits::default()
    };
    let mut budget = actor_snapshot_reader::ReadBudget::new(limits);
    assert_eq!(
        dir.read("earlier", 4, &mut budget).unwrap().unwrap(),
        b"paid"
    );
    assert_eq!(
        dir.read_main_section(&mut budget).unwrap().unwrap(),
        raw[..section]
    );
    let trace = hook.traces();
    assert_eq!((trace[0].bytes, trace[0].offset), (section, section as u64));
    assert_eq!(
        dir.read("earlier", 4, &mut budget).unwrap_err(),
        Error::BudgetExceeded
    );
    for limits in [
        ActorSnapshotLimits {
            file_bytes: section - 1,
            ..ActorSnapshotLimits::default()
        },
        ActorSnapshotLimits {
            aggregate_read_bytes: section - 1,
            ..ActorSnapshotLimits::default()
        },
    ] {
        let mut budget = actor_snapshot_reader::ReadBudget::new(limits);
        assert_eq!(
            dir.read_main_section(&mut budget).unwrap_err(),
            Error::BudgetExceeded
        );
    }
    assert!(hook.traces()[1..]
        .iter()
        .all(|trace| trace.bytes == compact_main::HEADER_BYTES
            && trace.offset == compact_main::HEADER_BYTES as u64));
}

#[tokio::test]
async fn compact_observation_does_not_claim_unseen_flat_or_complete_json_integrity() {
    let f = Fixture::new().await;
    let baseline = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let path = f.directory(&f.root.id).join("session.json");
    let raw = std::fs::read(&path).unwrap();
    let end = compact_main::section_length(&raw).unwrap();
    let mut flat: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    flat.as_object_mut().unwrap().remove(compact_main::MEMBER);
    flat["created_at"] = serde_json::json!(Utc::now() + chrono::Duration::days(1));
    flat["runtime_metadata"] = serde_json::json!({"project_id":"unseen-foreign"});
    let flat = serde_json::to_vec(&flat).unwrap();
    let mut damaged = raw[..end].to_vec();
    damaged.extend_from_slice(&flat[1..]);
    for bytes in [
        damaged,
        [raw[..end].to_vec(), b"invalid JSON suffix".to_vec()].concat(),
    ] {
        assert!(compact_main::validate_full_main(&bytes).is_err());
        std::fs::write(&path, &bytes).unwrap();
        let before = durable_tree(&f.home);
        assert_eq!(
            f.snapshot(&f.root.id, ActorSnapshotLimits::default())
                .await
                .unwrap(),
            baseline
        );
        assert_eq!(durable_tree(&f.home), before);
    }
}

#[tokio::test]
async fn compact_main_malformed_unsupported_missing_and_tight_caps_fail_without_writes() {
    let f = Fixture::new().await;
    let path = f.directory(&f.root.id).join("session.json");
    let raw = std::fs::read(&path).unwrap();
    let end = compact_main::section_length(&raw).unwrap();
    let prefix = compact_main::PREFIX.len();
    let mut bad_digit = raw.clone();
    bad_digit[prefix] = b'x';
    let mut huge = raw.clone();
    huge[prefix..prefix + 10].copy_from_slice(b"9999999999");
    let mut bad_middle = raw.clone();
    bad_middle[prefix + 10] = b'!';
    let mut bad_close = raw.clone();
    bad_close[end - 1] = b'!';
    let mut malformed = raw.clone();
    malformed[compact_main::HEADER_BYTES] = 0xff;
    let payload: serde_json::Value =
        serde_json::from_slice(&raw[compact_main::HEADER_BYTES..end - 2]).unwrap();
    let frame = |payload: &[u8]| {
        let mut bytes = compact_main::PREFIX.to_vec();
        bytes.extend_from_slice(format!("{:010}", payload.len()).as_bytes());
        bytes.extend_from_slice(&raw[prefix + 10..compact_main::HEADER_BYTES]);
        bytes.extend_from_slice(payload);
        bytes.extend_from_slice(b"},");
        bytes
    };
    let mut missing = payload.clone();
    missing.as_object_mut().unwrap().remove("project_id");
    let mut unknown = payload.clone();
    unknown["unknown"] = serde_json::json!(true);
    let serialized = serde_json::to_vec(&payload).unwrap();
    let mut duplicate = b"{\"id\":\"duplicate\",".to_vec();
    duplicate.extend_from_slice(&serialized[1..]);
    let mut nested_unknown = payload.clone();
    nested_unknown["authority_identity"]["unknown"] = serde_json::json!(true);
    let nested_duplicate = String::from_utf8(serialized.clone()).unwrap().replace(
        "\"authority_identity\":{",
        "\"authority_identity\":{\"kind\":\"ordinary\",",
    );
    let mut unsupported = raw.clone();
    let version = unsupported
        .windows(b"\"version\":1".len())
        .position(|w| w == b"\"version\":1")
        .unwrap();
    unsupported[version + b"\"version\":".len()] = b'4';
    let mut mismatched_v3 = raw.clone();
    mismatched_v3[..compact_main::PREFIX_V3.len()].copy_from_slice(compact_main::PREFIX_V3);
    for (bytes, error) in [
        (bad_digit, Error::InconsistentAuthority),
        (huge, Error::BudgetExceeded),
        (bad_middle, Error::InconsistentAuthority),
        (bad_close, Error::InconsistentAuthority),
        (malformed, Error::InconsistentAuthority),
        (
            raw[..compact_main::HEADER_BYTES - 1].to_vec(),
            Error::InconsistentAuthority,
        ),
        (raw[..end - 1].to_vec(), Error::InconsistentAuthority),
        (
            frame(&serde_json::to_vec(&missing).unwrap()),
            Error::InconsistentAuthority,
        ),
        (
            frame(&serde_json::to_vec(&unknown).unwrap()),
            Error::InconsistentAuthority,
        ),
        (frame(&duplicate), Error::InconsistentAuthority),
        (
            frame(&serde_json::to_vec(&nested_unknown).unwrap()),
            Error::InconsistentAuthority,
        ),
        (
            frame(nested_duplicate.as_bytes()),
            Error::InconsistentAuthority,
        ),
        (unsupported, Error::UnsupportedAuthority),
        (mismatched_v3, Error::InconsistentAuthority),
        (b"{}".to_vec(), Error::UnsupportedAuthority),
        (
            serde_json::to_vec(&f.root).unwrap(),
            Error::UnsupportedAuthority,
        ),
    ] {
        std::fs::write(&path, bytes).unwrap();
        let before = durable_tree(&f.home);
        assert_eq!(
            f.snapshot(&f.root.id, ActorSnapshotLimits::default())
                .await
                .unwrap_err(),
            error
        );
        assert_eq!(durable_tree(&f.home), before);
    }
    std::fs::remove_file(&path).unwrap();
    let before = durable_tree(&f.home);
    assert_eq!(
        f.snapshot(&f.root.id, ActorSnapshotLimits::default())
            .await
            .unwrap_err(),
        Error::InconsistentAuthority
    );
    assert_eq!(durable_tree(&f.home), before);
}

#[tokio::test]
async fn compact_main_retains_open_inode_after_filename_replace_and_counts_truncation() {
    let f = Fixture::new().await;
    let path = f.directory(&f.root.id).join("session.json");
    let raw = std::fs::read(&path).unwrap();
    let section = compact_main::section_length(&raw).unwrap();
    let directory =
        actor_snapshot_reader::Directory::open_absolute(&f.directory(&f.root.id)).unwrap();
    let hook = MainReadHook::install(&path, true);
    let _release = ReleaseMain(hook.clone());
    let read = tokio::task::spawn_blocking(move || {
        let mut budget = actor_snapshot_reader::ReadBudget::new(ActorSnapshotLimits::default());
        directory.read_main_section(&mut budget).unwrap().unwrap()
    });
    let opened = hook.clone();
    tokio::task::spawn_blocking(move || opened.entered())
        .await
        .unwrap();
    std::fs::rename(&path, path.with_extension("retained")).unwrap();
    symlink("/etc/passwd", &path).unwrap();
    hook.release();
    assert_eq!(read.await.unwrap(), raw[..section]);
    assert_eq!(
        (hook.traces()[0].bytes, hook.traces()[0].offset),
        (section, section as u64)
    );
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(path.with_extension("retained"), &path).unwrap();
    let hook = MainReadHook::install(&path, true);
    let _release = ReleaseMain(hook.clone());
    let directory =
        actor_snapshot_reader::Directory::open_absolute(&f.directory(&f.root.id)).unwrap();
    let read = tokio::task::spawn_blocking(move || {
        let mut budget = actor_snapshot_reader::ReadBudget::new(ActorSnapshotLimits::default());
        directory.read_main_section(&mut budget)
    });
    let opened = hook.clone();
    tokio::task::spawn_blocking(move || opened.entered())
        .await
        .unwrap();
    // Already opened/stat'ed real file becomes shorter; partial bytes are paid.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len((section - 1) as u64)
        .unwrap();
    hook.release();
    assert_eq!(
        read.await.unwrap().unwrap_err(),
        Error::InconsistentAuthority
    );
    assert_eq!(
        (hook.traces()[0].bytes, hook.traces()[0].offset),
        (section - 1, (section - 1) as u64)
    );
}

fn assert_snapshot_physical_guards_held(home: &Path) {
    for name in [
        SESSION_LIFECYCLE_LOCK_FILE,
        RUNTIME_TASK_TRANSACTION_LOCK_FILE,
    ] {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(home.join(name))
            .unwrap();
        let result = FileExt::try_lock_exclusive(&file);
        if result.is_ok() {
            FileExt::unlock(&file).unwrap();
        }
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    }
}
fn competing_snapshot_writer(
    store: Arc<SessionStoreV2>,
    mut root: Session,
) -> (std::thread::JoinHandle<()>, std::sync::mpsc::Receiver<()>) {
    let (done, receiver) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        root.messages
            .push(bamboo_domain::Message::user("after actual reader finished"));
        runtime.block_on(store.save_session(&root)).unwrap();
        done.send(()).unwrap();
    });
    (writer, receiver)
}

#[tokio::test]
async fn compact_started_reader_keeps_actual_guards_after_caller_abort_then_writer_reopens() {
    let f = Fixture::new().await;
    let second = Arc::new(SessionStoreV2::new(f.home.clone()).await.unwrap());
    let hook = MainReadHook::install(&f.directory(&f.root.id).join("session.json"), true);
    let _release = ReleaseMain(hook.clone());
    let (store, root) = (f.store.clone(), f.root.id.clone());
    let reader = tokio::spawn(async move {
        store
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                &root,
                &root,
                ActorSnapshotLimits::default(),
            )
            .await
    });
    let opened = hook.clone();
    tokio::task::spawn_blocking(move || opened.entered())
        .await
        .unwrap();
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
    assert_snapshot_physical_guards_held(&f.home);
    let (writer, done) = competing_snapshot_writer(second, f.root.clone());
    assert!(matches!(
        done.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    hook.release();
    done.recv_timeout(MAIN_DEADLINE).unwrap();
    writer.join().unwrap();
    hook.completed();
    let reopened = SessionStoreV2::new(f.home.clone()).await.unwrap();
    let saved = reopened.load_session(&f.root.id).await.unwrap().unwrap();
    assert_eq!(
        saved.messages.last().unwrap().content,
        "after actual reader finished"
    );
    assert_eq!(saved.created_at, f.root.created_at);
}

#[test]
fn compact_started_reader_keeps_guards_after_whole_runtime_shutdown() {
    struct RequestDropped(std::sync::mpsc::Sender<()>);
    impl Drop for RequestDropped {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let f = runtime.block_on(Fixture::new());
    let second = Arc::new(
        runtime
            .block_on(SessionStoreV2::new(f.home.clone()))
            .unwrap(),
    );
    let hook = MainReadHook::install(&f.directory(&f.root.id).join("session.json"), true);
    let _release = ReleaseMain(hook.clone());
    let (dropped, observed) = std::sync::mpsc::channel();
    let (store, root) = (f.store.clone(), f.root.id.clone());
    let request = runtime.spawn(async move {
        let _dropped = RequestDropped(dropped);
        store
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                &root,
                &root,
                ActorSnapshotLimits::default(),
            )
            .await
    });
    hook.entered();
    runtime.shutdown_background();
    observed.recv_timeout(MAIN_DEADLINE).unwrap(); // The actual inner future dropped.
    assert_snapshot_physical_guards_held(&f.home);
    let (writer, done) = competing_snapshot_writer(second, f.root.clone());
    assert!(matches!(
        done.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    hook.release();
    done.recv_timeout(MAIN_DEADLINE).unwrap();
    writer.join().unwrap();
    hook.completed();
    let independent = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    independent.block_on(async {
        assert!(request.await.unwrap_err().is_cancelled());
        let reopened = SessionStoreV2::new(f.home.clone()).await.unwrap();
        let saved = reopened.load_session(&f.root.id).await.unwrap().unwrap();
        assert_eq!(
            saved.messages.last().unwrap().content,
            "after actual reader finished"
        );
        assert_eq!(saved.created_at, f.root.created_at);
    });
}

#[tokio::test]
async fn compact_large_root_mode_and_supervisor_keep_existing_committed_proof_checks() {
    let f = Fixture::new().await;
    let supervisor = f
        .store
        .get_or_create_default_supervisor("model")
        .await
        .unwrap();
    for id in [&f.root.id, &supervisor.session_id] {
        let mut session = f.store.load_session(id).await.unwrap().unwrap();
        add_private_history(&mut session);
        f.store.save_session(&session).await.unwrap();
        let operation = RootModeOperationRequest {
            session_id: id.clone(),
            operation_id: format!("0:{}", Uuid::new_v4()),
            birth_token: session.root_mode_birth_token(),
            expected_epoch: 0,
            requested_enabled: true,
            action: RootModeOperationAction::Select,
        };
        assert!(matches!(
            f.store.root_mode_operation(&operation).await.unwrap(),
            RootModeOperationDecision::Terminal(_)
        ));
        let saved = f.store.load_session(id).await.unwrap().unwrap();
        assert!(saved.root_orchestration_only);
        assert_eq!(saved.root_mode_transition_epoch, 1);
        assert_eq!(saved.root_mode_operations.len(), 1);
        let dir = f.home.join("sessions").join(id);
        assert!(
            crate::v2::cold_main::read(dir.join("session.json"))
                .await
                .unwrap()
                .len()
                > 512 * 1024
        );
        let before = durable_tree(&f.home);
        assert_eq!(
            f.store
                .actor_subtree_snapshot(
                    ActorSnapshotPrincipal::host_owner(),
                    id,
                    id,
                    ActorSnapshotLimits::default()
                )
                .await
                .unwrap()
                .nodes
                .len(),
            1
        );
        assert_eq!(durable_tree(&f.home), before);
        // A readable proof mismatch still rejects; the Main optimization does
        // not replace the committed Root/Supervisor consistency validators.
        let proof = dir.join(root_context::ROOT_TOOL_AUTHORITY_PROOF_FILE);
        let original = std::fs::read(&proof).unwrap();
        let mut value: serde_json::Value = serde_json::from_slice(&original).unwrap();
        assert_eq!(value["root_mode_transition_epoch"], 1);
        value["root_mode_transition_epoch"] = serde_json::json!(99);
        std::fs::write(&proof, serde_json::to_vec(&value).unwrap()).unwrap();
        assert_eq!(
            f.store
                .actor_subtree_snapshot(
                    ActorSnapshotPrincipal::host_owner(),
                    id,
                    id,
                    ActorSnapshotLimits::default()
                )
                .await
                .unwrap_err(),
            Error::StaleAuthority
        );
        std::fs::write(&proof, original).unwrap();
    }
}

// v2 is deliberately opt-in. These fixtures use the real Child runtime write
// boundary, and the view still reads only its existing bounded capabilities.
impl Fixture {
    async fn snapshot_v2(
        &self,
        subtree: &str,
        limits: ActorSnapshotLimits,
    ) -> Result<bamboo_domain::PublicActorSubtreeSnapshotV2, Error> {
        self.store
            .actor_subtree_snapshot_v2(
                ActorSnapshotPrincipal::host_owner(),
                &self.root.id,
                subtree,
                limits,
            )
            .await
    }

    async fn activate_local(&self, child: &Session, lifetime: chrono::Duration) -> ActorActivation {
        self.store.ensure_actor(&child.id).await.unwrap();
        self.store
            .bind_control_plane(
                &child.id,
                bamboo_domain::ActorControlPlaneBinding {
                    policy_revision: None,
                    placement_intent: Some(bamboo_domain::ActorPlacementIntent::Local),
                },
            )
            .await
            .unwrap();
        let now = Utc::now();
        let activation = self
            .store
            .claim_activation(&ActorActivationClaim {
                actor_id: child.id.clone(),
                run_id: "PRIVATE-NATIVE-RUN".into(),
                lease_owner: "PRIVATE-NATIVE-HOST".into(),
                lease_expires_at: now + lifetime,
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        self.store
            .start_activation(&activation.fence(), Utc::now())
            .await
            .unwrap()
    }

    fn stamp_native_placement(&self, child: &mut Session, activation: &ActorActivation) {
        let owner =
            bamboo_domain::ChildActorRuntimeWrite::from_session(activation.fence(), child).unwrap();
        self.store
            .stamp_native_child_placement(child, &owner)
            .unwrap();
    }

    async fn local_checkpoint(
        &self,
        child: &mut Session,
        activation: &ActorActivation,
        state: &str,
    ) {
        for (key, value) in [
            ("runtime.local_task.state", state.to_string()),
            ("runtime.local_task.run_id", activation.run_id.clone()),
            (
                "runtime.local_task.child_birth",
                child.created_at.to_rfc3339(),
            ),
            ("runtime.local_task.observed_at", Utc::now().to_rfc3339()),
            ("runtime.kind", "external".into()),
            ("external.agent_id", "local-actor".into()),
            ("external.protocol", "actor".into()),
        ] {
            child.metadata.insert(key.into(), value);
        }
        child.metadata.remove("runtime.local_task.reason");
        child.metadata.remove("runtime.local_task.instance");
        if state == "stop_unconfirmed" {
            child.metadata.insert(
                "runtime.local_task.reason".into(),
                "execution_stop_unconfirmed".into(),
            );
        } else if state == "stopped" {
            child.metadata.insert(
                "runtime.local_task.instance".into(),
                uuid::Uuid::new_v4().to_string(),
            );
        }
        self.save_local_observation(child, activation).await;
    }

    async fn save_local_observation(&self, child: &mut Session, activation: &ActorActivation) {
        let owner =
            bamboo_domain::ChildActorRuntimeWrite::from_session(activation.fence(), child).unwrap();
        self.store
            .save_child_actor_runtime(bamboo_domain::ChildActorRuntimeSave {
                owner: &owner,
                session: child,
                runtime_only: true,
                inherited: None,
                finalized_wait: None,
                input: None,
                publish: Arc::new(|_| {}),
            })
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn snapshot_v2_diagnostics_are_sidecar_only_private_and_leave_v1_exact() {
    use bamboo_domain::{PublicLocalTaskReason as Reason, PublicLocalTaskState as State};
    let f = Fixture::new().await;
    let mut child = f.child("native-diagnostic-child", &f.root).await;
    let activation = f.activate_local(&child, chrono::Duration::minutes(5)).await;
    let old = f
        .snapshot(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let main = fs::read(f.directory(&child.id).join("session.json"))
        .await
        .unwrap();
    f.local_checkpoint(&mut child, &activation, "running").await;
    let running = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(running.schema_version, 2);
    assert!(running.snapshot_id.starts_with("as2-"));
    assert!((30001..=300000).contains(&running.refresh_after_ms.unwrap()));
    let observation = running.nodes[0].local_task.as_ref().unwrap();
    assert_eq!(observation.state, State::Running);
    assert_eq!(observation.reason, None);
    assert_eq!(
        observation.lease_expires_at,
        Some(activation.lease_expires_at)
    );
    assert_eq!(
        observation.observed_at.unwrap().to_rfc3339(),
        child.metadata["runtime.local_task.observed_at"]
    );
    assert_eq!(
        fs::read(f.directory(&child.id).join("session.json"))
            .await
            .unwrap(),
        main
    );
    let current_v1 = f
        .snapshot(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(old.snapshot_id, current_v1.snapshot_id);
    assert_eq!(old.nodes, current_v1.nodes);
    assert_ne!(old.stream_cursor, current_v1.stream_cursor);
    let mut old_wire = serde_json::to_value(&old).unwrap();
    old_wire["stream_cursor"] = serde_json::json!(current_v1.stream_cursor);
    assert_eq!(old_wire, serde_json::to_value(&current_v1).unwrap());
    assert_eq!(running.nodes[0].actor, current_v1.nodes[0]);
    assert!(running.nodes[0].actor.placement_class.is_none());

    f.local_checkpoint(&mut child, &activation, "stop_unconfirmed")
        .await;
    let unknown = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_ne!(running.stream_cursor, unknown.stream_cursor);
    assert_ne!(running.snapshot_id, unknown.snapshot_id);
    assert_eq!(unknown.refresh_after_ms, None);
    let observation = unknown.nodes[0].local_task.as_ref().unwrap();
    assert_eq!(observation.state, State::StopUnconfirmed);
    assert_eq!(observation.reason, Some(Reason::ExecutionStopUnconfirmed));
    assert_eq!(
        unknown.nodes[0].actor.activation.as_ref().unwrap().status,
        bamboo_domain::ActorActivationStatus::Running
    );
    assert_eq!(
        unknown.nodes[0].actor.revision.session_metadata_version,
        child.metadata_version
    );
    assert_eq!(
        unknown.nodes[0].actor.revision,
        running.nodes[0].actor.revision
    );

    f.local_checkpoint(&mut child, &activation, "stopped").await;
    // The stop proof must remain visible even when its actual lease expired.
    f.edit(&child.id, "actor-authority.json", |v| {
        v["activation"]["lease_expires_at"] =
            serde_json::json!(Utc::now() - chrono::Duration::seconds(1))
    })
    .await;
    let before_read = durable_tree(&f.home);
    let stopped = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let observation = stopped.nodes[0].local_task.as_ref().unwrap();
    assert_eq!(observation.state, State::Stopped);
    assert_eq!(observation.reason, None);
    assert_eq!(
        stopped.nodes[0].actor.activation.as_ref().unwrap().status,
        bamboo_domain::ActorActivationStatus::Running
    );
    assert_eq!(
        stopped.nodes[0].actor.logical_state,
        Some(ActorLogicalState::Active)
    );
    assert_eq!(durable_tree(&f.home), before_read);
    let wire = serde_json::to_string(&stopped).unwrap();
    for private in [
        "PRIVATE",
        "instance",
        "run_id",
        "child_birth",
        "runtime.",
        "external.",
        "lease_owner",
        "lease_epoch",
        "messages",
    ] {
        assert!(!wire.contains(private), "leaked {private}");
    }
    let json = serde_json::to_value(&stopped).unwrap();
    assert_eq!(json["nodes"][0].as_object().unwrap().len(), 11);
    assert_eq!(json["nodes"][0]["local_task"].as_object().unwrap().len(), 4);
    assert!(json["nodes"][0].get("actor").is_none());
}

#[tokio::test]
async fn snapshot_v2_native_placement_is_bound_to_the_exact_attempt() {
    let f = Fixture::new().await;
    let mut child = f.child("native-placement-child", &f.root).await;
    let activation = f.activate_local(&child, chrono::Duration::minutes(5)).await;
    let v1 = f
        .snapshot(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    f.stamp_native_placement(&mut child, &activation);
    f.local_checkpoint(&mut child, &activation, "running").await;
    let placed = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(
        placed.nodes[0].actor.placement_class,
        Some(ActorPlacementClass::Local)
    );
    let wire = serde_json::to_string(&placed).unwrap();
    assert!(!wire.contains(&child.metadata[NATIVE_CHILD_PLACEMENT_KEY]));
    assert!(!wire.contains(&activation.lease_owner));

    let sidecar = f.directory(&child.id).join(RUNTIME_SIDECAR_FILE);
    let original = fs::read(&sidecar).await.unwrap();
    f.edit(&child.id, RUNTIME_SIDECAR_FILE, |v| {
        v["metadata"][NATIVE_CHILD_PLACEMENT_KEY] = serde_json::json!({"invalid": true});
    })
    .await;
    let malformed = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!(malformed.nodes[0].actor.placement_class.is_none());
    assert_eq!(malformed.nodes[0].local_task, placed.nodes[0].local_task);
    fs::write(sidecar, original).await.unwrap();

    let current_v1 = f
        .snapshot(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(v1.nodes, current_v1.nodes);
    assert_eq!(v1.snapshot_id, current_v1.snapshot_id);

    f.store
        .finish_activation_observed(
            &activation.fence(),
            Utc::now(),
            bamboo_domain::ActorActivationFinish::Succeeded,
        )
        .await
        .unwrap();
    let replacement = f.activate_local(&child, chrono::Duration::minutes(5)).await;
    assert_eq!(activation.run_id, replacement.run_id);
    assert_ne!(activation.activation_id, replacement.activation_id);
    // Keep the previous placement stamp even when the other observation fields
    // describe the new attempt with the same run and Child birth.
    f.local_checkpoint(&mut child, &replacement, "running")
        .await;
    let replaced = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!(replaced.nodes[0].actor.placement_class.is_none());
    assert_eq!(
        replaced.nodes[0].local_task.as_ref().unwrap().state,
        bamboo_domain::PublicLocalTaskState::Running
    );

    f.stamp_native_placement(&mut child, &replacement);
    f.save_local_observation(&mut child, &replacement).await;
    let rebound = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(
        rebound.nodes[0].actor.placement_class,
        Some(ActorPlacementClass::Local)
    );
    assert_ne!(replaced.stream_cursor, rebound.stream_cursor);
}

#[tokio::test]
async fn snapshot_v2_expiry_changes_only_derived_identity_and_rearms_remaining_running() {
    use bamboo_domain::{PublicLocalTaskReason as Reason, PublicLocalTaskState as State};
    let f = Fixture::new().await;
    let mut soon = f.child("expires-first", &f.root).await;
    let mut later = f.child("expires-later", &f.root).await;
    let long = f.activate_local(&later, chrono::Duration::minutes(5)).await;
    f.local_checkpoint(&mut later, &long, "running").await;
    let short = f.activate_local(&soon, chrono::Duration::seconds(5)).await;
    f.stamp_native_placement(&mut soon, &short);
    f.local_checkpoint(&mut soon, &short, "running").await;
    let first = f
        .snapshot_v2(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!((1000..=5000).contains(&first.refresh_after_ms.unwrap()));
    assert_eq!(
        first
            .nodes
            .iter()
            .find(|node| node.actor.actor_id == soon.id)
            .unwrap()
            .actor
            .placement_class,
        Some(ActorPlacementClass::Local)
    );
    let v1 = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let durable = durable_tree(&f.home);
    let wait = (short.lease_expires_at - Utc::now())
        .to_std()
        .unwrap_or_default();
    tokio::time::sleep(wait + Duration::from_millis(20)).await;
    let expired = f
        .snapshot_v2(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(first.stream_cursor, expired.stream_cursor);
    assert_ne!(first.snapshot_id, expired.snapshot_id);
    assert!((30001..=300000).contains(&expired.refresh_after_ms.unwrap()));
    let expired_node = expired
        .nodes
        .iter()
        .find(|n| n.actor.actor_id == soon.id)
        .unwrap();
    assert!(expired_node.actor.placement_class.is_none());
    let observation = expired_node.local_task.as_ref().unwrap();
    assert_eq!(observation.state, State::StopUnconfirmed);
    assert_eq!(observation.reason, Some(Reason::LeaseExpiredWithoutStop));
    assert_eq!(observation.observed_at, Some(short.lease_expires_at));
    assert_eq!(observation.lease_expires_at, Some(short.lease_expires_at));
    let repeated = f
        .snapshot_v2(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(expired.snapshot_id, repeated.snapshot_id);
    assert_eq!(expired.stream_cursor, repeated.stream_cursor);
    assert_eq!(expired.nodes, repeated.nodes);
    assert_eq!(
        v1,
        f.snapshot(&f.root.id, ActorSnapshotLimits::default())
            .await
            .unwrap()
    );
    assert_eq!(durable_tree(&f.home), durable);
}

#[tokio::test]
async fn snapshot_v2_suppresses_stale_malformed_foreign_and_root_diagnostics() {
    let f = Fixture::new().await;
    let mut child = f.child("invalid-diagnostic-child", &f.root).await;
    let activation = f.activate_local(&child, chrono::Duration::minutes(5)).await;
    f.stamp_native_placement(&mut child, &activation);
    f.local_checkpoint(&mut child, &activation, "stopped").await;
    let side_path = f.directory(&child.id).join(RUNTIME_SIDECAR_FILE);
    let original = fs::read(&side_path).await.unwrap();
    let baseline = f
        .snapshot(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    for (key, value) in [
        (
            "runtime.local_task.run_id",
            serde_json::json!("PRIVATE-OLD-RUN"),
        ),
        (
            "runtime.local_task.child_birth",
            serde_json::json!(child.created_at - chrono::Duration::seconds(1)),
        ),
        (
            "runtime.local_task.child_birth",
            serde_json::json!("not-a-date"),
        ),
        (
            "runtime.local_task.observed_at",
            serde_json::json!("private-invalid-time"),
        ),
        (
            "runtime.local_task.state",
            serde_json::json!({"private": "malformed"}),
        ),
        ("runtime.local_task.state", serde_json::json!("completed")),
        (
            "runtime.local_task.instance",
            serde_json::json!("private-invalid-uuid"),
        ),
        ("runtime.local_task.instance", serde_json::Value::Null),
        (
            "runtime.local_task.reason",
            serde_json::json!("private-error-text"),
        ),
        ("external.agent_id", serde_json::json!("remote-agent")),
        ("external.protocol", serde_json::json!("a2a_jsonrpc")),
        ("runtime.kind", serde_json::json!("foreign")),
    ] {
        fs::write(&side_path, &original).await.unwrap();
        f.edit(&child.id, RUNTIME_SIDECAR_FILE, |v| {
            v["metadata"][key] = value
        })
        .await;
        let before = durable_tree(&f.home);
        let diagnostic = f
            .snapshot_v2(&child.id, ActorSnapshotLimits::default())
            .await
            .unwrap();
        assert!(diagnostic.nodes[0].local_task.is_none(), "accepted {key}");
        assert!(
            diagnostic.nodes[0].actor.placement_class.is_none(),
            "projected native placement from invalid {key}"
        );
        assert_eq!(diagnostic.refresh_after_ms, None);
        assert_eq!(
            baseline,
            f.snapshot(&child.id, ActorSnapshotLimits::default())
                .await
                .unwrap(),
            "v1 changed for {key}"
        );
        assert_eq!(before, durable_tree(&f.home));
    }
    fs::write(&side_path, &original).await.unwrap();
    let row_path = f.directory(&child.id).join("actor-authority.json");
    let row = fs::read(&row_path).await.unwrap();
    for placement in [
        ActorPlacementClass::Remote,
        ActorPlacementClass::Docker,
        ActorPlacementClass::Ssh,
    ] {
        f.edit(&child.id, "actor-authority.json", |v| {
            v["activation"]["placement_ref"] =
                serde_json::json!({"class": placement, "lease_id": "PRIVATE-REMOTE-LEASE", "slot_epoch": 1})
        })
        .await;
        let view = f
            .snapshot_v2(&child.id, ActorSnapshotLimits::default())
            .await
            .unwrap();
        assert!(view.nodes[0].local_task.is_none());
        assert_eq!(view.nodes[0].actor.placement_class, Some(placement));
    }
    fs::write(row_path, row).await.unwrap();
    f.edit(&child.id, "actor-authority.json", |v| {
        v["actor"]["placement_intent"] = serde_json::Value::Null
    })
    .await;
    assert!(f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap()
        .nodes[0]
        .local_task
        .is_none());
    // A Root with otherwise exact local proof still cannot become a Child task.
    let root_activation = f
        .activate_local(&f.root, chrono::Duration::minutes(5))
        .await;
    f.edit(&f.root.id, RUNTIME_SIDECAR_FILE, |v| {
        v["metadata"]["runtime.local_task.state"] = "running".into();
        v["metadata"]["runtime.local_task.run_id"] = root_activation.run_id.clone().into();
        v["metadata"]["runtime.local_task.child_birth"] = serde_json::json!(f.root.created_at);
        v["metadata"]["runtime.local_task.observed_at"] = serde_json::json!(Utc::now());
    })
    .await;
    assert!(f
        .snapshot_v2(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap()
        .nodes[0]
        .local_task
        .is_none());
}

#[tokio::test]
async fn snapshot_v2_reads_more_than_eight_mib_with_default_limits() {
    let f = Fixture::new().await;
    let child_count = 67;
    let private_context = "x".repeat(128 * 1024);
    for index in 0..child_count {
        let child = f
            .child(&format!("snapshot-child-{index:02}"), &f.root)
            .await;
        f.edit(&child.id, RUNTIME_SIDECAR_FILE, |runtime| {
            runtime["metadata"]["test-private-context"] = private_context.clone().into();
        })
        .await;
    }

    let limits = ActorSnapshotLimits::default();
    let snapshot = f.snapshot_v2(&f.root.id, limits).await.unwrap();
    assert_eq!(snapshot.nodes.len(), child_count + 1);
    assert_eq!(
        f.snapshot_v2(
            &f.root.id,
            ActorSnapshotLimits {
                aggregate_read_bytes: 8 * 1024 * 1024,
                ..limits
            },
        )
        .await
        .unwrap_err(),
        Error::BudgetExceeded
    );
}

#[tokio::test]
async fn host_inspector_counts_private_runtime_bytes_without_exposing_them() {
    let f = Fixture::new().await;
    let private_context = format!("PRIVATE-CONTEXT-{}", "x".repeat(128 * 1024));
    let inspector = ActorSnapshotLimits::host_inspector();
    for count in 1..=512 {
        let child = f.child(&format!("child-{count}"), &f.root).await;
        f.edit(&child.id, RUNTIME_SIDECAR_FILE, |runtime| {
            runtime["metadata"]["test-private-context"] = private_context.clone().into();
        })
        .await;
        if count == 128 {
            assert_eq!(
                host_v2(&f, &f.root.id, ActorSnapshotLimits::default())
                    .await
                    .unwrap_err(),
                Error::BudgetExceeded
            );
        }
        if count == 360 {
            let snapshot = host_v2(&f, &f.root.id, inspector).await.unwrap();
            assert_eq!(snapshot.nodes.len(), 361);
            let json = serde_json::to_string(&snapshot).unwrap();
            assert!(!json.contains("PRIVATE-CONTEXT-"));
            assert!(!json.contains("test-private-context"));
        }
    }
    assert_eq!(
        host_v2(&f, "child-1", inspector).await.unwrap_err(),
        Error::BudgetExceeded
    );
}

#[tokio::test]
async fn larger_runtime_sidecars_still_count_toward_snapshot_read_budgets() {
    let f = Fixture::new().await;
    let child = f.child("large-runtime-child", &f.root).await;
    let runtime = f.directory(&child.id).join(RUNTIME_SIDECAR_FILE);
    let mut payload = fs::read(&runtime).await.unwrap();
    payload.resize(768 * 1024, b' ');
    fs::write(&runtime, &payload).await.unwrap();

    let default = ActorSnapshotLimits::default();
    let snapshot = f.snapshot_v2(&f.root.id, default).await.unwrap();
    assert_eq!(snapshot.nodes.len(), 2);
    for limits in [
        ActorSnapshotLimits {
            file_bytes: payload.len() - 1,
            ..default
        },
        ActorSnapshotLimits {
            aggregate_read_bytes: payload.len(),
            ..default
        },
    ] {
        assert_eq!(
            f.snapshot_v2(&f.root.id, limits).await.unwrap_err(),
            Error::BudgetExceeded
        );
    }
}

#[tokio::test]
async fn presentation_and_actor_rows_keep_their_existing_file_caps() {
    let f = Fixture::new().await;
    let child = f.child("bounded-evidence-child", &f.root).await;
    f.store.ensure_actor(&child.id).await.unwrap();
    let default = ActorSnapshotLimits::default();
    for file in [session_metadata::FILE_NAME, "actor-authority.json"] {
        let path = f.directory(&child.id).join(file);
        let original = fs::read(&path).await.unwrap();
        let mut payload = original.clone();
        payload.resize(512 * 1024, b' ');
        fs::write(&path, &payload).await.unwrap();
        f.snapshot_v2(&f.root.id, default).await.unwrap();
        payload.push(b' ');
        fs::write(&path, &payload).await.unwrap();
        assert_eq!(
            f.snapshot_v2(&f.root.id, default).await.unwrap_err(),
            Error::BudgetExceeded,
            "{file}"
        );
        fs::write(&path, original).await.unwrap();
    }
}

#[tokio::test]
async fn snapshot_v2_preserves_read_and_exact_wire_budgets() {
    let f = Fixture::new().await;
    let mut child = f.child("bounded-diagnostic-child", &f.root).await;
    let activation = f.activate_local(&child, chrono::Duration::minutes(5)).await;
    f.local_checkpoint(&mut child, &activation, "running").await;
    let snapshot = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let size = serde_json::to_vec(&snapshot).unwrap().len();
    assert_eq!(
        f.snapshot_v2(
            &child.id,
            ActorSnapshotLimits {
                response_bytes: size,
                ..Default::default()
            }
        )
        .await
        .unwrap()
        .snapshot_id,
        snapshot.snapshot_id
    );
    assert_eq!(
        f.snapshot_v2(
            &child.id,
            ActorSnapshotLimits {
                response_bytes: size - 1,
                ..Default::default()
            }
        )
        .await
        .unwrap_err(),
        Error::BudgetExceeded
    );
    for limits in [
        ActorSnapshotLimits {
            file_reads: 1,
            ..Default::default()
        },
        ActorSnapshotLimits {
            aggregate_read_bytes: 1,
            ..Default::default()
        },
        ActorSnapshotLimits {
            file_bytes: 1,
            ..Default::default()
        },
        ActorSnapshotLimits {
            nodes: 1,
            ..Default::default()
        },
    ] {
        assert_eq!(
            f.snapshot_v2(&child.id, limits).await.unwrap_err(),
            Error::BudgetExceeded
        );
    }
    let runtime = f.directory(&child.id).join(RUNTIME_SIDECAR_FILE);
    let outside = f.home.join("outside-runtime.json");
    fs::rename(&runtime, &outside).await.unwrap();
    symlink(&outside, &runtime).unwrap();
    assert!(f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .is_err());
}

#[tokio::test]
async fn snapshot_v1_keeps_golden_identity_and_exact_wire_shape() {
    let f = Fixture::new().await;
    let snapshot = f
        .snapshot(&f.root.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(
        snapshot.snapshot_id,
        "as1-e5acd22dec72bfe4fd36dd4481a6637f84c817784f2b4cbca05c9a1227d9d96f"
    );
    let wire = serde_json::to_value(&snapshot).unwrap();
    assert_eq!(wire.as_object().unwrap().len(), 6);
    assert_eq!(wire["nodes"][0].as_object().unwrap().len(), 10);
    assert!(wire.get("refresh_after_ms").is_none());
    assert!(wire["nodes"][0].get("local_task").is_none());
    assert_eq!(snapshot.nodes[0].revision.session_metadata_version, 0);
}

#[tokio::test]
async fn snapshot_v2_running_requires_live_owner_and_refresh_is_transport_only() {
    let f = Fixture::new().await;
    let mut child = f.child("native-refresh-child", &f.root).await;
    let activation = f
        .activate_local(&child, chrono::Duration::seconds(45))
        .await;
    f.local_checkpoint(&mut child, &activation, "running").await;
    let first = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!((30001..=45000).contains(&first.refresh_after_ms.unwrap()));
    tokio::time::sleep(Duration::from_millis(5)).await;
    let later = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert!(later.refresh_after_ms.unwrap() < first.refresh_after_ms.unwrap());
    assert_eq!(later.snapshot_id, first.snapshot_id);
    assert_eq!(later.stream_cursor, first.stream_cursor);
    let row_path = f.directory(&child.id).join("actor-authority.json");
    let row = fs::read(&row_path).await.unwrap();
    for (status, logical) in [
        ("succeeded", "cold"),
        ("cancelled", "cold"),
        ("failed", "failed"),
        ("cancelled", "retired"),
    ] {
        fs::write(&row_path, &row).await.unwrap();
        f.edit(&child.id, "actor-authority.json", |v| {
            v["activation"]["status"] = status.into();
            v["actor"]["state"] = logical.into();
            v["activation"]["finished_at"] = serde_json::json!(Utc::now());
            v["activation"]["lease_expires_at"] =
                serde_json::json!(Utc::now() - chrono::Duration::seconds(1));
        })
        .await;
        let snapshot = f
            .snapshot_v2(&child.id, ActorSnapshotLimits::default())
            .await
            .unwrap();
        assert!(
            snapshot.nodes[0].local_task.is_none(),
            "terminal {status}/{logical} cannot appear running or expired-unknown"
        );
        assert_eq!(snapshot.refresh_after_ms, None);
    }
    fs::write(&row_path, &row).await.unwrap();
    f.edit(&child.id, "actor-authority.json", |v| {
        v["activation"]["lease_expires_at"] =
            serde_json::json!(Utc::now() + chrono::Duration::days(30));
    })
    .await;
    let too_far = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    assert_eq!(too_far.refresh_after_ms, None);
    assert_eq!(
        too_far.nodes[0].local_task.as_ref().unwrap().state,
        bamboo_domain::PublicLocalTaskState::Running
    );
    fs::write(&row_path, &row).await.unwrap();
    f.local_checkpoint(&mut child, &activation, "stop_unconfirmed")
        .await;
    f.edit(&child.id, RUNTIME_SIDECAR_FILE, |v| {
        v["metadata"]["runtime.local_task.instance"] = uuid::Uuid::new_v4().to_string().into();
    })
    .await;
    assert!(f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap()
        .nodes[0]
        .local_task
        .is_none());
}

#[tokio::test]
async fn snapshot_v2_and_v1_recheck_live_authority_after_slow_physical_read() {
    async fn crossed_deadline(v2: bool, host_owner: bool) {
        let f = Fixture::new().await;
        let mut child = f.child("authority-expiry-child", &f.root).await;
        let activation = f.activate_local(&child, chrono::Duration::seconds(5)).await;
        f.local_checkpoint(&mut child, &activation, "running").await;
        // A Child caller is proven before the Root Main is opened. Pause that
        // later real read so its otherwise-valid authority expires in flight.
        let hook = MainReadHook::install(&f.directory(&f.root.id).join("session.json"), true);
        let _release = ReleaseMain(hook.clone());
        let principal = if host_owner {
            ActorSnapshotPrincipal::host_owner()
        } else {
            ActorSnapshotPrincipal::live_actor(activation.fence())
        };
        let store = f.store.clone();
        let root_id = f.root.id.clone();
        let child_id = child.id.clone();
        let reader = tokio::spawn(async move {
            if v2 {
                store
                    .actor_subtree_snapshot_v2(
                        principal,
                        &root_id,
                        &child_id,
                        ActorSnapshotLimits::default(),
                    )
                    .await
                    .map(|snapshot| {
                        snapshot.nodes[0]
                            .local_task
                            .as_ref()
                            .map(|observation| observation.state)
                    })
            } else {
                store
                    .actor_subtree_snapshot(
                        principal,
                        &root_id,
                        &child_id,
                        ActorSnapshotLimits::default(),
                    )
                    .await
                    .map(|_| None)
            }
        });
        let opened = hook.clone();
        tokio::task::spawn_blocking(move || opened.entered())
            .await
            .unwrap();
        assert_snapshot_physical_guards_held(&f.home);
        let before = durable_tree(&f.home);
        let wait = (activation.lease_expires_at - Utc::now())
            .to_std()
            .unwrap_or_default();
        tokio::time::sleep(wait + Duration::from_millis(20)).await;
        hook.release();
        let result = reader.await.unwrap();
        if host_owner {
            // Diagnostic time is captured after the read, so a slow read must
            // not return a running observation from its obsolete start time.
            assert_eq!(
                result.unwrap(),
                Some(bamboo_domain::PublicLocalTaskState::StopUnconfirmed)
            );
        } else {
            assert_eq!(result.unwrap_err(), Error::UnauthorizedScope);
        }
        assert_eq!(before, durable_tree(&f.home));
    }
    tokio::join!(
        crossed_deadline(false, false),
        crossed_deadline(true, false),
        crossed_deadline(true, true)
    );
}

#[tokio::test]
async fn snapshot_v2_explicit_unknown_survives_retirement_without_physical_stop_proof() {
    use bamboo_domain::{ActorActivationStatus, PublicLocalTaskReason, PublicLocalTaskState};
    let f = Fixture::new().await;
    let mut child = f.child("retired-unknown-child", &f.root).await;
    let activation = f.activate_local(&child, chrono::Duration::minutes(5)).await;
    f.local_checkpoint(&mut child, &activation, "stop_unconfirmed")
        .await;
    let before = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    // This real control-plane operation cancels/retires authority. It neither
    // joins a native task nor drains resources, so cannot prove physical stop.
    let retired = f.store.retire_actor(&child.id, Utc::now()).await.unwrap();
    assert_eq!(retired.actor.state, ActorLogicalState::Retired);
    assert_eq!(
        retired.activation.as_ref().unwrap().status,
        ActorActivationStatus::Cancelled
    );
    let durable = durable_tree(&f.home);
    let snapshot = f
        .snapshot_v2(&child.id, ActorSnapshotLimits::default())
        .await
        .unwrap();
    let node = &snapshot.nodes[0];
    assert_eq!(node.actor.logical_state, Some(ActorLogicalState::Retired));
    assert_eq!(
        node.actor.activation.as_ref().unwrap().status,
        ActorActivationStatus::Cancelled
    );
    let observation = node.local_task.as_ref().unwrap();
    assert_eq!(observation.state, PublicLocalTaskState::StopUnconfirmed);
    assert_eq!(
        observation.reason,
        Some(PublicLocalTaskReason::ExecutionStopUnconfirmed)
    );
    assert_eq!(
        observation.observed_at,
        before.nodes[0].local_task.as_ref().unwrap().observed_at
    );
    assert_eq!(snapshot.refresh_after_ms, None);
    assert_ne!(snapshot.stream_cursor, before.stream_cursor);
    assert_eq!(
        node.actor.revision.session_metadata_version,
        child.metadata_version
    );
    assert_eq!(durable_tree(&f.home), durable);
}
