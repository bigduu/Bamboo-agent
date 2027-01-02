use std::collections::BTreeSet;

use bamboo_domain::{
    ActorPlacementClass, ActorPlacementRef, HostPlacementIntent, HostPlacementRequest,
    HostRegistryError, ProjectId, WorkerHostCapabilities, WorkerHostRegistration,
    WorkerRunReservationCheck, WorkerSlotLease,
};
use chrono::{DateTime, Duration, Utc};

use super::FileHostRegistry;

fn set(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

fn capabilities(class: ActorPlacementClass) -> WorkerHostCapabilities {
    WorkerHostCapabilities {
        placement_class: class,
        project_ids: [ProjectId::parse("project-a").unwrap()].into(),
        allow_unscoped_project: false,
        trust_zone: "trusted".into(),
        workspace_labels: set(&["clean-git"]),
        executors: set(&["bamboo-runtime"]),
        tools: set(&["Glob"]),
        network_zones: set(&["internal"]),
        network_isolation: true,
        allowed_permission_modes: None,
    }
}

fn registration(
    host_ref: &str,
    generation: &str,
    previous: Option<&str>,
    now: DateTime<Utc>,
    max_slots: u16,
    class: ActorPlacementClass,
) -> WorkerHostRegistration {
    WorkerHostRegistration {
        host_ref: host_ref.into(),
        mailbox: format!("mailbox-{host_ref}"),
        role: Some("worker-pool".into()),
        connection_generation: generation.into(),
        credential_expires_at: now + Duration::minutes(5),
        observed_at: now,
        lease_expires_at: now + Duration::minutes(2),
        expected_connection_generation: previous.map(str::to_owned),
        max_slots,
        capabilities: capabilities(class),
    }
}

fn request(now: DateTime<Utc>) -> HostPlacementRequest {
    HostPlacementRequest {
        intent: HostPlacementIntent::Auto,
        actor_id: "child-a".into(),
        run_id: "run-a".into(),
        project_id: Some(ProjectId::parse("project-a").unwrap()),
        trust_zone: "trusted".into(),
        workspace_label: Some("clean-git".into()),
        executor: "bamboo-runtime".into(),
        required_tools: set(&["Glob"]),
        network_zone: Some("internal".into()),
        require_network_isolation: true,
        effective_permission_mode: bamboo_domain::PermissionMode::Default,
        preferred_host_ref: None,
        now,
        lease_expires_at: now + Duration::seconds(30),
    }
}

async fn registry(home: &std::path::Path) -> FileHostRegistry {
    FileHostRegistry::new(home.to_path_buf()).await.unwrap()
}

fn run_check(lease: &WorkerSlotLease, now: DateTime<Utc>) -> WorkerRunReservationCheck {
    WorkerRunReservationCheck {
        placement_ref: ActorPlacementRef {
            class: ActorPlacementClass::Remote,
            lease_id: lease.lease_id.clone(),
            slot_epoch: Some(lease.epoch),
        },
        actor_id: lease.actor_id.clone(),
        run_id: lease.run_id.clone(),
        observed_host_ref: lease.host_ref.clone(),
        observed_connection_generation: lease.connection_generation.clone(),
        now,
    }
}

#[tokio::test]
async fn independent_stores_atomically_reserve_one_slot() {
    let dir = tempfile::tempdir().unwrap();
    let first = registry(dir.path()).await;
    let second = registry(dir.path()).await;
    let now = Utc::now();
    first
        .observe_host(registration(
            "host-a",
            "generation-a",
            None,
            now,
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();

    let (a, b) = tokio::join!(
        first.reserve_slot(request(now)),
        second.reserve_slot(request(now))
    );
    assert_eq!(a.is_ok() as u8 + b.is_ok() as u8, 1);
    assert!(matches!(
        a.err().or_else(|| b.err()),
        Some(HostRegistryError::Busy)
    ));
}

#[tokio::test]
async fn new_connection_fences_old_slot_and_stale_observation() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    registry
        .observe_host(registration(
            "host-a",
            "generation-a",
            None,
            now,
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    let old = registry.reserve_slot(request(now)).await.unwrap();

    registry
        .observe_host(registration(
            "host-a",
            "generation-b",
            Some("generation-a"),
            now + Duration::seconds(1),
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    assert!(matches!(
        registry
            .validate_slot(&old, now + Duration::seconds(1))
            .await,
        Err(HostRegistryError::StaleLease)
    ));
    assert!(matches!(
        registry.release_slot(&old).await,
        Err(HostRegistryError::StaleLease)
    ));
    let mut next_request = request(now + Duration::seconds(1));
    next_request.run_id = "run-b".into();
    let next = registry.reserve_slot(next_request).await.unwrap();
    assert_eq!(next.slot, old.slot);
    assert!(next.epoch > old.epoch);
    assert_ne!(next.lease_id, old.lease_id);

    let stale = registration(
        "host-a",
        "generation-a",
        Some("generation-a"),
        now + Duration::seconds(2),
        1,
        ActorPlacementClass::Remote,
    );
    assert!(matches!(
        registry.observe_host(stale).await,
        Err(HostRegistryError::StaleGeneration)
    ));
    assert_eq!(
        registry
            .inspect_host("host-a")
            .await
            .unwrap()
            .unwrap()
            .connection_generation,
        "generation-b"
    );
}

#[tokio::test]
async fn hard_constraints_reject_pinned_host_without_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    registry
        .observe_host(registration(
            "host-local",
            "generation-local",
            None,
            now,
            1,
            ActorPlacementClass::Local,
        ))
        .await
        .unwrap();
    let mut remote = registration(
        "host-remote",
        "generation-remote",
        None,
        now,
        4,
        ActorPlacementClass::Remote,
    );
    remote.capabilities.trust_zone = "public".into();
    remote.capabilities.workspace_labels.clear();
    registry.observe_host(remote).await.unwrap();

    let mut pinned = request(now);
    pinned.intent = HostPlacementIntent::PinnedHost {
        host_ref: "host-remote".into(),
    };
    assert!(matches!(
        registry.reserve_slot(pinned).await,
        Err(HostRegistryError::PinnedUnavailable)
    ));

    let mut wrong_executor = request(now);
    wrong_executor.executor = "other-runtime".into();
    assert!(matches!(
        registry.reserve_slot(wrong_executor).await,
        Err(HostRegistryError::NoEligibleHost)
    ));
    let mut wrong_tool = request(now);
    wrong_tool.required_tools.insert("Shell".into());
    assert!(matches!(
        registry.reserve_slot(wrong_tool).await,
        Err(HostRegistryError::NoEligibleHost)
    ));
    let mut wrong_network = request(now);
    wrong_network.network_zone = Some("public".into());
    assert!(matches!(
        registry.reserve_slot(wrong_network).await,
        Err(HostRegistryError::NoEligibleHost)
    ));
    let mut wrong_project = request(now);
    wrong_project.project_id = Some(ProjectId::parse("project-b").unwrap());
    assert!(matches!(
        registry.reserve_slot(wrong_project).await,
        Err(HostRegistryError::NoEligibleHost)
    ));
    assert_eq!(
        registry.reserve_slot(request(now)).await.unwrap().host_ref,
        "host-local"
    );
}

#[tokio::test]
async fn renewal_replaces_exact_token_and_revocation_fences_current_generation() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    registry
        .observe_host(registration(
            "host-a",
            "generation-a",
            None,
            now,
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    let original = registry.reserve_slot(request(now)).await.unwrap();
    let mut weakened = registration(
        "host-a",
        "generation-a",
        Some("generation-a"),
        now + Duration::seconds(5),
        1,
        ActorPlacementClass::Remote,
    );
    weakened.capabilities.trust_zone = "public".into();
    assert!(matches!(
        registry.observe_host(weakened).await,
        Err(HostRegistryError::Busy)
    ));
    let renewed = registry
        .renew_slot(
            &original,
            now + Duration::seconds(5),
            now + Duration::seconds(45),
        )
        .await
        .unwrap();
    assert!(matches!(
        registry
            .validate_slot(&original, now + Duration::seconds(6))
            .await,
        Err(HostRegistryError::StaleLease)
    ));
    registry
        .validate_slot(&renewed, now + Duration::seconds(6))
        .await
        .unwrap();
    assert!(matches!(
        registry
            .revoke_host("host-a", "generation-older", now + Duration::seconds(7))
            .await,
        Err(HostRegistryError::StaleGeneration)
    ));
    registry
        .revoke_host("host-a", "generation-a", now + Duration::seconds(7))
        .await
        .unwrap();
    assert!(matches!(
        registry
            .validate_slot(&renewed, now + Duration::seconds(7))
            .await,
        Err(HostRegistryError::StaleLease)
    ));
}

#[tokio::test]
async fn auto_selection_is_deterministic_and_respects_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    for host in ["host-b", "host-a"] {
        registry
            .observe_host(registration(
                host,
                &format!("generation-{host}"),
                None,
                now,
                1,
                ActorPlacementClass::Remote,
            ))
            .await
            .unwrap();
    }
    let first = registry.reserve_slot(request(now)).await.unwrap();
    assert_eq!(first.host_ref, "host-a");
    let mut second_request = request(now);
    second_request.run_id = "run-b".into();
    assert!(matches!(
        registry.reserve_slot(second_request.clone()).await,
        Err(HostRegistryError::Busy)
    ));
    second_request.actor_id = "child-b".into();
    let second = registry.reserve_slot(second_request).await.unwrap();
    assert_eq!(second.host_ref, "host-b");
}

#[test]
fn permission_allowlist_is_exact_and_only_omission_is_legacy() {
    use bamboo_domain::PermissionMode::{Auto, BypassPermissions, Default, Plan};
    let caps = capabilities(ActorPlacementClass::Remote);
    let mut value = serde_json::to_value(&caps).unwrap();
    assert!(value.get("allowed_permission_modes").is_none());
    assert!(caps.allows_permission_mode(BypassPermissions));
    for invalid in [serde_json::json!(null), serde_json::json!(["all"])] {
        value["allowed_permission_modes"] = invalid;
        assert!(serde_json::from_value::<WorkerHostCapabilities>(value.clone()).is_err());
    }
    value["allowed_permission_modes"] = serde_json::json!([]);
    let empty: WorkerHostCapabilities = serde_json::from_value(value.clone()).unwrap();
    assert!(!empty.allows_permission_mode(Default));
    value["allowed_permission_modes"] = serde_json::json!(["auto", "plan"]);
    let restricted: WorkerHostCapabilities = serde_json::from_value(value).unwrap();
    assert!(restricted.allows_permission_mode(Plan));
    assert!(restricted.allows_permission_mode(Auto));
    assert!(!restricted.allows_permission_mode(BypassPermissions));
}

#[tokio::test]
async fn concurrent_first_observations_share_one_pool_without_oversubscription() {
    for width in [4, 8] {
        let dir = tempfile::tempdir().unwrap();
        let now = Utc::now();
        let mut parents = Vec::new();
        for _ in 0..width {
            let store = registry(dir.path()).await;
            // All parents start discovery before the first batch commits.
            assert!(store.observed_generations().await.unwrap().is_empty());
            parents.push(store);
        }
        let observations: Vec<_> = (0..width)
            .map(|i| {
                registration(
                    &format!("worker-{i}"),
                    &format!("gen-{i}"),
                    None,
                    now,
                    1,
                    ActorPlacementClass::Remote,
                )
            })
            .collect();
        let task = move |i: usize| HostPlacementRequest {
            intent: HostPlacementIntent::Pool {
                pool_id: "worker-pool".into(),
            },
            actor_id: format!("child-{i}"),
            run_id: format!("run-{i}"),
            ..request(now)
        };
        let mut running = tokio::task::JoinSet::new();
        for (i, store) in parents.into_iter().enumerate() {
            let mut batch = observations.clone();
            batch.rotate_left(i);
            running.spawn(async move {
                let hosts = store.observe_pool_hosts(batch).await.unwrap();
                assert_eq!(hosts.len(), width);
                store
                    .reserve_fenced_slot(task(i), &hosts)
                    .await
                    .unwrap()
                    .lease
            });
        }
        let mut selected = BTreeSet::new();
        while let Some(result) = running.join_next().await {
            let lease = result.unwrap();
            assert_eq!((lease.slot, lease.epoch), (0, 1));
            assert!(selected.insert(lease.host_ref));
        }
        assert_eq!(selected.len(), width);
        let store = registry(dir.path()).await;
        let hosts = store.observe_pool_hosts(observations).await.unwrap();
        assert_eq!(hosts.len(), width);
        assert!(hosts.iter().all(|host| host.active_slots(now) == 1));
        assert!(matches!(
            store.reserve_fenced_slot(task(width), &hosts).await,
            Err(HostRegistryError::NoEligibleHost)
        ));
        // One batch publication plus one atomic commit per reservation.
        let state: serde_json::Value = serde_json::from_slice(
            &std::fs::read(dir.path().join("worker-host-registry.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(state["revision"], width + 1);
    }
}

#[tokio::test]
async fn pool_reuses_newer_observations_but_never_restores_a_replaced_generation() {
    let dir = tempfile::tempdir().unwrap();
    let store = registry(dir.path()).await;
    let now = Utc::now();
    let mut old = registration(
        "host",
        "old",
        None,
        now - Duration::seconds(2),
        1,
        ActorPlacementClass::Remote,
    );
    let original = store.observe_host(old.clone()).await.unwrap();
    let snapshot = store.observed_generations().await.unwrap();
    old.expected_connection_generation = snapshot.get("host").cloned();
    let mut newer = old.clone();
    newer.observed_at = now;
    newer.lease_expires_at = now + Duration::minutes(2);
    store.observe_pool_hosts(vec![newer.clone()]).await.unwrap();
    let held = store
        .reserve_fenced_slot(request(now), &[original])
        .await
        .unwrap()
        .lease;
    let reused = store.observe_pool_hosts(vec![old.clone()]).await.unwrap();
    assert_eq!(reused[0].observed_at, now);
    assert_eq!(reused[0].slots.get(&held.slot), Some(&held));

    let mut replacement = newer.clone();
    replacement.connection_generation = "new".into();
    let current = store
        .observe_pool_hosts(vec![replacement.clone()])
        .await
        .unwrap();
    assert_eq!(current[0].connection_generation, "new");
    assert!(current[0].slots.is_empty());
    assert_eq!(current[0].next_slot_epoch, held.epoch);
    // A concurrent observer of the same reconnect may use its winner.
    assert_eq!(
        store.observe_pool_hosts(vec![replacement]).await.unwrap(),
        current
    );
    let other = registration("other", "gen", None, now, 1, ActorPlacementClass::Remote);
    let admitted = store.observe_pool_hosts(vec![newer, other]).await.unwrap();
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].host_ref, "other");
    assert_eq!(
        store.inspect_host("host").await.unwrap().as_ref(),
        current.first()
    );
    assert!(matches!(
        store.reserve_fenced_slot(request(now), &reused).await,
        Err(HostRegistryError::NoEligibleHost)
    ));
}

#[tokio::test]
async fn pool_cannot_reuse_a_different_identity_grant_or_expired_observation() {
    let dir = tempfile::tempdir().unwrap();
    let store = registry(dir.path()).await;
    let now = Utc::now();
    let grant = registration("host", "gen", None, now, 1, ActorPlacementClass::Remote);
    let registered = store.observe_host(grant.clone()).await.unwrap();
    for field in [
        "mailbox",
        "role",
        "credential",
        "slots",
        "permission",
        "expired",
    ] {
        let mut changed = grant.clone();
        match field {
            "mailbox" => changed.mailbox = "another".into(),
            "role" => changed.role = Some("another".into()),
            "credential" => changed.credential_expires_at += Duration::seconds(1),
            "slots" => changed.max_slots = 2,
            "permission" => changed.capabilities.allowed_permission_modes = Some(BTreeSet::new()),
            _ => {
                changed.observed_at = now - Duration::minutes(1);
                changed.lease_expires_at = now;
            }
        }
        assert!(
            store
                .observe_pool_hosts(vec![changed])
                .await
                .unwrap()
                .is_empty(),
            "{field}"
        );
    }
    assert_eq!(store.inspect_host("host").await.unwrap(), Some(registered));
}

#[tokio::test]
async fn fenced_reservations_share_load_only_within_the_observed_pool() {
    use bamboo_domain::PermissionMode::{BypassPermissions, Default};
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    let mut observed = Vec::new();
    for name in ["a-unrelated", "b-broad", "c-limited"] {
        let mut grant = registration(
            name,
            "generation",
            None,
            now,
            2,
            ActorPlacementClass::Remote,
        );
        grant.capabilities.allowed_permission_modes = Some(if name == "c-limited" {
            [Default].into()
        } else {
            [Default, BypassPermissions].into()
        });
        let host = registry.observe_host(grant).await.unwrap();
        if name != "a-unrelated" {
            observed.push(host);
        }
    }
    let task = |id: &str| HostPlacementRequest {
        intent: HostPlacementIntent::Pool {
            pool_id: "worker-pool".into(),
        },
        actor_id: format!("child-{id}"),
        run_id: format!("run-{id}"),
        ..request(now)
    };
    // Both parents saw two idle workers. One should take the narrower
    // grant and the next must see that reservation under the same lock.
    let (one, two) = tokio::join!(
        registry.reserve_fenced_slot(task("one"), &observed),
        registry.reserve_fenced_slot(task("two"), &observed)
    );
    assert_eq!(
        BTreeSet::from([one.unwrap().mailbox, two.unwrap().mailbox]),
        set(&["mailbox-b-broad", "mailbox-c-limited"])
    );
    let tied = registry
        .reserve_fenced_slot(task("tie"), &observed)
        .await
        .unwrap();
    assert_eq!(tied.lease.host_ref, "c-limited");
    registry.release_slot(&tied.lease).await.unwrap();
    let mut restricted = task("bypass");
    restricted.effective_permission_mode = BypassPermissions;
    assert_eq!(
        restricted.blocker(&observed[1]),
        Some(bamboo_domain::PlacementBlocker::PermissionMode)
    );
    let mut pinned = restricted.clone();
    pinned.intent = HostPlacementIntent::PinnedHost {
        host_ref: "c-limited".into(),
    };
    assert!(matches!(
        registry.reserve_fenced_slot(pinned, &observed).await,
        Err(HostRegistryError::PinnedUnavailable)
    ));
    assert_eq!(
        registry
            .reserve_fenced_slot(restricted.clone(), &observed)
            .await
            .unwrap()
            .lease
            .host_ref,
        "b-broad"
    );
    // Idle, unrelated or under-permissioned machines cannot absorb a
    // saturated worker's restricted tasks.
    let mut denied = task("denied");
    denied.effective_permission_mode = BypassPermissions;
    assert!(matches!(
        registry.reserve_fenced_slot(denied, &observed).await,
        Err(HostRegistryError::NoEligibleHost)
    ));
}

#[tokio::test]
async fn fenced_reservations_reject_stale_destinations_and_rotate_equal_peers() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    let mut observed = vec![];
    for name in ["b", "a"] {
        observed.push(
            registry
                .observe_host(registration(
                    name,
                    "old",
                    None,
                    now,
                    1,
                    ActorPlacementClass::Remote,
                ))
                .await
                .unwrap(),
        );
    }
    for expected in ["a", "b", "a"] {
        let slot = registry
            .reserve_fenced_slot(request(now), &observed)
            .await
            .unwrap();
        assert_eq!(slot.lease.host_ref, expected);
        registry.release_slot(&slot.lease).await.unwrap();
    }
    registry
        .observe_host(registration(
            "b",
            "new",
            Some("old"),
            now,
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    observed[1].mailbox = "other".into();
    assert!(matches!(
        registry.reserve_fenced_slot(request(now), &observed).await,
        Err(HostRegistryError::NoEligibleHost)
    ));
}

#[tokio::test]
async fn expired_slot_can_be_reused_but_old_owner_cannot_renew_or_release_it() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    registry
        .observe_host(registration(
            "host-a",
            "generation-a",
            None,
            now,
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    let mut short = request(now);
    short.lease_expires_at = now + Duration::seconds(1);
    let old = registry.reserve_slot(short).await.unwrap();
    registry.validate_slot(&old, now).await.unwrap();
    assert!(matches!(
        registry.validate_slot(&old, old.expires_at).await,
        Err(HostRegistryError::StaleLease)
    ));
    let later = now + Duration::seconds(2);
    let mut retry = request(later);
    retry.run_id = "run-b".into();
    let current = registry.reserve_slot(retry).await.unwrap();
    assert!(current.epoch > old.epoch);
    assert!(matches!(
        registry
            .renew_slot(&old, later, later + Duration::seconds(20))
            .await,
        Err(HostRegistryError::StaleLease)
    ));
    assert!(matches!(
        registry.release_slot(&old).await,
        Err(HostRegistryError::StaleLease)
    ));
    assert_eq!(
        registry
            .inspect_slot_by_lease_id(&current.lease_id, "child-a", "run-b", later)
            .await
            .unwrap(),
        current
    );
}

#[tokio::test]
async fn run_preflight_requires_exact_live_placement_and_observed_connection() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    registry
        .observe_host(registration(
            "host-a",
            "generation-a",
            None,
            now,
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    let lease = registry.reserve_slot(request(now)).await.unwrap();
    let check = run_check(&lease, now + Duration::seconds(1));
    let preflight = registry
        .validate_run_reservation(check.clone())
        .await
        .unwrap();
    assert_eq!(preflight.lease, lease);
    assert_eq!(preflight.mailbox, "mailbox-host-a");
    assert_eq!(preflight.role.as_deref(), Some("worker-pool"));

    let mut missing_epoch = check.clone();
    missing_epoch.placement_ref.slot_epoch = None;
    assert!(matches!(
        registry.validate_run_reservation(missing_epoch).await,
        Err(HostRegistryError::Invalid)
    ));
    let mut wrong_epoch = check.clone();
    wrong_epoch.placement_ref.slot_epoch = Some(lease.epoch + 1);
    assert!(matches!(
        registry.validate_run_reservation(wrong_epoch).await,
        Err(HostRegistryError::StaleLease)
    ));

    let mut wrong = check.clone();
    wrong.actor_id = "other-actor".into();
    assert!(matches!(
        registry.validate_run_reservation(wrong).await,
        Err(HostRegistryError::StaleLease)
    ));
    let mut wrong = check.clone();
    wrong.run_id = "other-run".into();
    assert!(matches!(
        registry.validate_run_reservation(wrong).await,
        Err(HostRegistryError::StaleLease)
    ));
    let mut wrong = check.clone();
    wrong.observed_host_ref = "host-b".into();
    assert!(matches!(
        registry.validate_run_reservation(wrong).await,
        Err(HostRegistryError::StaleLease)
    ));
    let mut wrong = check.clone();
    wrong.observed_connection_generation = "generation-b".into();
    assert!(matches!(
        registry.validate_run_reservation(wrong).await,
        Err(HostRegistryError::StaleLease)
    ));
    let mut wrong = check.clone();
    wrong.placement_ref.class = ActorPlacementClass::Local;
    assert!(matches!(
        registry.validate_run_reservation(wrong).await,
        Err(HostRegistryError::StaleLease)
    ));
    let mut wrong = check.clone();
    wrong.placement_ref.lease_id = "other-lease".into();
    assert!(matches!(
        registry.validate_run_reservation(wrong).await,
        Err(HostRegistryError::StaleLease)
    ));
    let mut unbounded = check.clone();
    unbounded.placement_ref.lease_id = "x".repeat(129);
    assert!(matches!(
        registry.validate_run_reservation(unbounded).await,
        Err(HostRegistryError::Invalid)
    ));
    let mut expired = check;
    expired.now = lease.expires_at;
    assert!(matches!(
        registry.validate_run_reservation(expired).await,
        Err(HostRegistryError::StaleLease)
    ));
}

#[tokio::test]
async fn run_preflight_follows_renewal_but_fences_replacement_and_release() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    registry
        .observe_host(registration(
            "host-a",
            "generation-a",
            None,
            now,
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    let old = registry.reserve_slot(request(now)).await.unwrap();
    let renewed = registry
        .renew_slot(
            &old,
            now + Duration::seconds(5),
            now + Duration::seconds(45),
        )
        .await
        .unwrap();
    assert_eq!(old.lease_id, renewed.lease_id);
    assert_eq!(
        registry
            .validate_run_reservation(run_check(&old, now + Duration::seconds(6)))
            .await
            .unwrap()
            .lease,
        renewed
    );
    registry
        .observe_host(registration(
            "host-a",
            "generation-b",
            Some("generation-a"),
            now + Duration::seconds(7),
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    assert!(matches!(
        registry
            .validate_run_reservation(run_check(&old, now + Duration::seconds(8)))
            .await,
        Err(HostRegistryError::StaleLease)
    ));
    let mut next_request = request(now + Duration::seconds(8));
    next_request.run_id = "run-b".into();
    let replacement = registry.reserve_slot(next_request).await.unwrap();
    registry
        .validate_run_reservation(run_check(&replacement, now + Duration::seconds(9)))
        .await
        .unwrap();
    registry.release_slot(&replacement).await.unwrap();
    assert!(matches!(
        registry
            .validate_run_reservation(run_check(&replacement, now + Duration::seconds(9)))
            .await,
        Err(HostRegistryError::StaleLease)
    ));
}

#[tokio::test]
async fn initialized_marker_prevents_lost_registry_from_resetting_leases() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path()).await;
    let now = Utc::now();
    registry
        .observe_host(registration(
            "host-a",
            "generation-a",
            None,
            now,
            1,
            ActorPlacementClass::Remote,
        ))
        .await
        .unwrap();
    std::fs::remove_file(dir.path().join("worker-host-registry.json")).unwrap();
    assert!(matches!(
        registry.inspect_host("host-a").await,
        Err(HostRegistryError::Corrupt)
    ));
}
