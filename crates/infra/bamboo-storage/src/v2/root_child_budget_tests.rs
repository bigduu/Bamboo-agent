use super::*;

use bamboo_domain::{
    ActorActivationClaim, ActorActivationFinish, ActorDirectoryPort, ActorPlacementClass,
    ActorPlacementRef, AdmissionGate, IdleChildDraftCall, Session, Storage,
};
use chrono::Duration;

const MODEL: &str = "model";

fn activation(child: &Session, now: DateTime<Utc>, remote: bool) -> ActorActivationClaim {
    ActorActivationClaim {
        actor_id: child.id.clone(),
        run_id: format!("run-{}", child.id),
        lease_owner: if remote { "remote-host" } else { "local-host" }.into(),
        lease_expires_at: now + Duration::seconds(60),
        inbox_generation: 0,
        placement_ref: remote.then(|| ActorPlacementRef {
            class: ActorPlacementClass::Remote,
            lease_id: "remote-slot".into(),
            slot_epoch: Some(1),
        }),
        now,
    }
}

#[tokio::test]
async fn nested_and_draft_births_share_retained_capacity_across_independent_stores(
) -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let budget = RootChildBudget {
        max_descendants: NonZeroU32::new(2),
        ..Default::default()
    };
    let first = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let second = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let root = Session::new("tree", MODEL);
    first.save_session(&root).await?;
    let original =
        IdleChildDraftCall::new(&root, "assistant", "draft-one", &serde_json::json!({}))?;
    let parent = Session::new_child_of(original.child_id(), &root, MODEL, "parent");
    first
        .commit_or_read_idle_child_draft(&original, Some(&parent), &AdmissionGate::default())
        .await?
        .expect("the first Child can be admitted");

    let call = IdleChildDraftCall::new(&parent, "assistant", "draft-two", &serde_json::json!({}))?;
    let nested = Session::new_child_of(call.child_id(), &parent, MODEL, "nested");
    let sibling = Session::new_child_of("sibling", &root, MODEL, "sibling");
    let draft_gate = AdmissionGate::default();
    let (ordinary, draft) = tokio::join!(
        first.save_session(&sibling),
        second.commit_or_read_idle_child_draft(&call, Some(&nested), &draft_gate),
    );
    let (winner, refused, error) = match (ordinary, draft) {
        (Ok(()), Err(error)) => (&sibling, &nested, error),
        (Err(error), Ok(Some(_))) => (&nested, &sibling, error),
        other => panic!("exactly one new Child may be admitted: {other:?}"),
    };
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert!(error
        .to_string()
        .contains("root child descendant limit reached"));
    drop(first);
    drop(second);

    let reopened = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    assert!(reopened.load_session(&refused.id).await?.is_none());
    assert!(
        !home
            .path()
            .join("sessions/tree/children")
            .join(&refused.id)
            .exists(),
        "refusing a birth must not leave a Child directory behind"
    );
    assert_eq!(
        reopened
            .commit_or_read_idle_child_draft(&original, None, &AdmissionGate::default())
            .await?
            .unwrap()
            .created_at,
        parent.created_at
    );
    let saved_winner = reopened.load_session(&winner.id).await?.unwrap();
    if winner.id == nested.id {
        assert_eq!(
            reopened
                .commit_or_read_idle_child_draft(&call, None, &AdmissionGate::default())
                .await?
                .unwrap()
                .created_at,
            saved_winner.created_at
        );
    }
    reopened.save_session(&saved_winner).await?;
    assert_eq!(
        reopened.save_session(refused).await.unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(reopened.delete_session(&winner.id).await?);
    if refused.id == nested.id {
        let committed = reopened
            .commit_or_read_idle_child_draft(&call, Some(&nested), &AdmissionGate::default())
            .await?
            .expect("the nested draft can use the released Root slot");
        assert_eq!(committed.created_at, nested.created_at);
    } else {
        reopened.save_session(refused).await?;
    }
    Ok(())
}

#[tokio::test]
async fn nested_idle_child_draft_rejects_deleted_ancestor() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().into()).await?;
    let root = Session::new("tree", MODEL);
    let middle = Session::new_child_of("middle", &root, MODEL, "middle");
    let parent = Session::new_child_of("parent", &middle, MODEL, "parent");
    for session in [&root, &middle, &parent] {
        store.save_session(session).await?;
    }
    let existing_call =
        IdleChildDraftCall::new(&parent, "assistant", "committed", &serde_json::json!({}))?;
    let existing = Session::new_child_of(existing_call.child_id(), &parent, MODEL, "committed");
    store
        .commit_or_read_idle_child_draft(&existing_call, Some(&existing), &AdmissionGate::default())
        .await?
        .expect("valid ancestry can publish a nested draft");
    let call = IdleChildDraftCall::new(&parent, "assistant", "draft", &serde_json::json!({}))?;
    let draft = Session::new_child_of(call.child_id(), &parent, MODEL, "draft");

    let peer = SessionStoreV2::new(home.path().into()).await?;
    assert!(peer.delete_session(&middle.id).await?);
    assert!(peer.load_session(&parent.id).await?.is_some());
    let replay_error = store
        .commit_or_read_idle_child_draft(&existing_call, None, &AdmissionGate::default())
        .await
        .unwrap_err();
    assert!(
        replay_error.to_string().contains("parent lineage changed"),
        "{replay_error}"
    );
    assert!(peer.load_session(&existing.id).await?.is_some());
    let error = store
        .commit_or_read_idle_child_draft(&call, Some(&draft), &AdmissionGate::default())
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("parent lineage changed"),
        "{error}"
    );
    assert!(peer.load_session(&draft.id).await?.is_none());
    assert!(!home
        .path()
        .join("sessions/tree/children")
        .join(&draft.id)
        .exists());
    Ok(())
}

#[tokio::test]
async fn remote_and_native_claims_share_a_slot_and_completion_releases_it() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let budget = RootChildBudget {
        max_active: NonZeroU32::new(1),
        ..Default::default()
    };
    let first = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let second = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let root = Session::new("tree", MODEL);
    let other_root = Session::new("other-tree", MODEL);
    let parent = Session::new_child_of("native", &root, MODEL, "native");
    let nested = Session::new_child_of("remote", &parent, MODEL, "remote");
    let independent = Session::new_child_of("independent", &other_root, MODEL, "independent");
    for session in [&root, &other_root, &parent, &nested, &independent] {
        first.save_session(session).await?;
    }
    let now = Utc::now();
    let native = activation(&parent, now, false);
    let remote = activation(&nested, now, true);
    let (one, two) = tokio::join!(
        first.claim_activation(&native),
        second.claim_activation(&remote),
    );
    let (winning, denied, lease) = match (one, two) {
        (Ok(lease), Err(ActorDirectoryError::RootChildAdmissionLimit)) => (&native, &remote, lease),
        (Err(ActorDirectoryError::RootChildAdmissionLimit), Ok(lease)) => (&remote, &native, lease),
        other => panic!("exactly one activation may be reserved: {other:?}"),
    };
    assert_eq!(first.claim_activation(winning).await.unwrap(), lease);
    second
        .claim_activation(&activation(&independent, now, false))
        .await
        .unwrap();
    assert!(second
        .inspect_actor(&denied.actor_id)
        .await
        .unwrap()
        .activation
        .is_none());
    first.start_activation(&lease.fence(), now).await.unwrap();
    first
        .finish_activation_observed(&lease.fence(), now, ActorActivationFinish::Succeeded)
        .await
        .unwrap();
    let retried = second.claim_activation(denied).await.unwrap();
    assert_eq!(retried.attempt, 1);
    Ok(())
}

#[tokio::test]
async fn expired_leases_release_capacity_after_restart_and_readmission_rechecks_it(
) -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let budget = RootChildBudget {
        max_active: NonZeroU32::new(1),
        ..Default::default()
    };
    let store = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let root = Session::new("tree", MODEL);
    let one = Session::new_child_of("one", &root, MODEL, "one");
    let two = Session::new_child_of("two", &root, MODEL, "two");
    for session in [&root, &one, &two] {
        store.save_session(session).await?;
    }
    let now = Utc::now();
    let old = store
        .claim_activation(&activation(&one, now, false))
        .await
        .unwrap();
    let old = store
        .renew_activation(
            &old.fence(),
            now,
            old.lease_expires_at + Duration::seconds(1),
        )
        .await
        .unwrap();
    drop(store);

    let reopened = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    assert_eq!(
        reopened
            .claim_activation(&activation(&two, now, false))
            .await,
        Err(ActorDirectoryError::RootChildAdmissionLimit)
    );
    let expired = old.lease_expires_at;
    let replacement = reopened
        .claim_activation(&activation(&two, expired, false))
        .await
        .unwrap();
    let later = expired + Duration::seconds(120);
    assert_eq!(
        reopened
            .renew_activation(&old.fence(), expired, later)
            .await,
        Err(ActorDirectoryError::RootChildAdmissionLimit)
    );
    assert_eq!(
        reopened.inspect_actor(&one.id).await.unwrap().activation,
        Some(old.clone())
    );
    reopened
        .finish_activation_observed(
            &replacement.fence(),
            expired,
            ActorActivationFinish::Cancelled,
        )
        .await
        .unwrap();
    let readmitted = reopened
        .renew_activation(&old.fence(), expired, later)
        .await
        .unwrap();
    assert_eq!(readmitted.fence(), old.fence());
    assert_eq!(readmitted.lease_expires_at, later);
    Ok(())
}

#[tokio::test]
async fn a_queued_renewal_rechecks_capacity_when_its_lease_has_expired() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let budget = RootChildBudget {
        max_active: NonZeroU32::new(1),
        ..Default::default()
    };
    let first = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let second = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let root = Session::new("tree", MODEL);
    let one = Session::new_child_of("one", &root, MODEL, "one");
    let two = Session::new_child_of("two", &root, MODEL, "two");
    for session in [&root, &one, &two] {
        first.save_session(session).await?;
    }
    let submitted_at = Utc::now() - Duration::minutes(2);
    let old = first
        .claim_activation(&activation(&one, submitted_at, false))
        .await
        .unwrap();
    let writer = first.acquire_session_maintenance_lock(&one.id).await?;
    let fence = old.fence();
    let now = Utc::now();
    let renewal = first.renew_activation(&fence, submitted_at, now + Duration::minutes(1));
    tokio::pin!(renewal);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut renewal)
            .await
            .is_err()
    );
    second
        .claim_activation(&activation(&two, now, true))
        .await
        .unwrap();
    drop(writer);
    assert_eq!(
        renewal.await,
        Err(ActorDirectoryError::RootChildAdmissionLimit)
    );
    assert_eq!(
        first.inspect_actor(&one.id).await.unwrap().activation,
        Some(old)
    );
    Ok(())
}

#[tokio::test]
async fn cumulative_births_race_across_draft_and_ordinary_and_survive_deletion() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let budget = RootChildBudget {
        max_births: NonZeroU32::new(2),
        ..Default::default()
    };
    let first = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let second = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let root = Session::new("tree", MODEL);
    let parent = Session::new_child_of("parent", &root, MODEL, "parent");
    first.save_session(&root).await?;
    first.save_session(&parent).await?;
    let call = IdleChildDraftCall::new(&parent, "assistant", "draft", &serde_json::json!({}))?;
    let nested = Session::new_child_of(call.child_id(), &parent, MODEL, "nested");
    let sibling = Session::new_child_of("sibling", &root, MODEL, "sibling");
    let gate = AdmissionGate::default();
    let (one, two) = tokio::join!(
        first.save_session(&sibling),
        second.commit_or_read_idle_child_draft(&call, Some(&nested), &gate),
    );
    let (winner, loser, error) = match (one, two) {
        (Ok(()), Err(error)) => (&sibling, &nested, error),
        (Err(error), Ok(Some(_))) => (&nested, &sibling, error),
        other => panic!("only one birth fits: {other:?}"),
    };
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert!(error.to_string().contains("birth budget"));
    drop((first, second));
    let store = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    store.save_session(winner).await?;
    assert!(store.delete_session(&winner.id).await?);
    drop(store);
    let store = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    for refused in [winner, loser] {
        assert_eq!(
            store.save_session(refused).await.unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }
    assert!(store.delete_session(&parent.id).await?);
    assert_eq!(
        store.save_session(&sibling).await.unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    Ok(())
}

#[tokio::test]
async fn cumulative_attempts_charge_only_new_claims_across_placements_and_restart() -> io::Result<()>
{
    let home = tempfile::tempdir()?;
    let budget = RootChildBudget {
        max_activations: NonZeroU32::new(2),
        max_active: NonZeroU32::new(1),
        ..Default::default()
    };
    let first = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let second = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let root = Session::new("tree", MODEL);
    let parent = Session::new_child_of("parent", &root, MODEL, "parent");
    let child = Session::new_child_of("child", &parent, MODEL, "child");
    for row in [&root, &parent, &child] {
        first.save_session(row).await?;
    }
    let now = Utc::now();
    let remote = activation(&child, now, true);
    let local = activation(&parent, now, false);
    let initial = first.claim_activation(&remote).await.unwrap();
    assert_eq!(
        second.claim_activation(&local).await,
        Err(ActorDirectoryError::RootChildAdmissionLimit)
    );
    first
        .finish_activation_observed(&initial.fence(), now, ActorActivationFinish::Cancelled)
        .await
        .unwrap();
    let (one, two) = tokio::join!(
        first.claim_activation(&local),
        second.claim_activation(&remote)
    );
    let (claim, lease) = match (one, two) {
        (
            Ok(lease),
            Err(
                ActorDirectoryError::RootChildActivationBudget
                | ActorDirectoryError::RootChildAdmissionLimit,
            ),
        ) => (&local, lease),
        (
            Err(
                ActorDirectoryError::RootChildActivationBudget
                | ActorDirectoryError::RootChildAdmissionLimit,
            ),
            Ok(lease),
        ) => (&remote, lease),
        other => panic!("only one new attempt fits: {other:?}"),
    };
    assert_eq!(first.claim_activation(claim).await.unwrap(), lease);
    first.start_activation(&lease.fence(), now).await.unwrap();
    let expired = lease.lease_expires_at;
    let renewed = first
        .renew_activation(&lease.fence(), expired, expired + Duration::seconds(90))
        .await
        .unwrap();
    first
        .finish_activation_observed(&renewed.fence(), expired, ActorActivationFinish::Succeeded)
        .await
        .unwrap();
    assert_eq!(
        second.claim_activation(&remote).await,
        Err(ActorDirectoryError::RootChildActivationBudget)
    );
    drop((first, second));
    let store = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    assert!(store.delete_session(&child.id).await?);
    drop(store);
    let store = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let replacement = Session::new_child_of(&child.id, &parent, MODEL, "replacement");
    store.save_session(&replacement).await?;
    assert_eq!(
        store
            .claim_activation(&activation(&replacement, Utc::now(), false))
            .await,
        Err(ActorDirectoryError::RootChildActivationBudget)
    );
    let other = Session::new("other", MODEL);
    let independent = Session::new_child_of("independent", &other, MODEL, "independent");
    store.save_session(&other).await?;
    store.save_session(&independent).await?;
    store
        .claim_activation(&activation(&independent, Utc::now(), false))
        .await
        .unwrap();
    Ok(())
}

#[tokio::test]
async fn cumulative_credit_alone_serializes_nested_competing_claims() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let budget = RootChildBudget {
        max_activations: NonZeroU32::new(1),
        ..Default::default()
    };
    let first = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let second = SessionStoreV2::new_with_root_child_budget(home.path().into(), budget).await?;
    let root = Session::new("tree", MODEL);
    let parent = Session::new_child_of("parent", &root, MODEL, "parent");
    let child = Session::new_child_of("child", &parent, MODEL, "child");
    for row in [&root, &parent, &child] {
        first.save_session(row).await?;
    }
    let now = Utc::now();
    let local = activation(&parent, now, false);
    let remote = activation(&child, now, true);
    let (one, two) = tokio::join!(
        first.claim_activation(&local),
        second.claim_activation(&remote)
    );
    match (one, two) {
        (Ok(_), Err(ActorDirectoryError::RootChildActivationBudget))
        | (Err(ActorDirectoryError::RootChildActivationBudget), Ok(_)) => {}
        other => panic!("one shared credit admits exactly one reservation: {other:?}"),
    }
    Ok(())
}
