//! Exercise the same complete tree, including the Supervisor runtime overlay,
//! as a locally executing Child. Only synthetic data enters this store.
use super::*;
use bamboo_domain::{
    ActorActivationClaim, ActorDirectoryPort, ChildActorRuntimeWrite, SessionAuthorityIdentity,
    SupervisorManagementMutation, SupervisorManagementRequest,
};
use chrono::{Duration, Utc};

async fn setup(home: &Path, chunks: usize) -> (SessionStoreV2, ChildActorRuntimeWrite) {
    let store = SessionStoreV2::for_test(home).await;
    let supervisor = store
        .get_or_create_default_supervisor("model")
        .await
        .unwrap();
    store
        .mutate_supervisor_management(&SupervisorManagementRequest {
            supervisor: (&supervisor).into(),
            expected_state_revision: 0,
            mutation: SupervisorManagementMutation::ConfigureProjectScope {
                allowed_projects: ["project-a".parse().unwrap()].into(),
            },
        })
        .await
        .unwrap();
    let mut root = store.expect_session(&supervisor.session_id).await;
    // The long-lived Supervisor has substantial non-transcript state too.
    root.metadata.insert("data".into(), "a".repeat(330 * 1024));
    for _ in 0..chunks {
        root.add_message(Message::user("r".repeat(64 * 1024)));
    }
    store.save_session(&root).await.unwrap();
    let child = Session::new_child_of("child", &root, "model", "Child");
    store.save_session(&child).await.unwrap();
    let now = Utc::now();
    let activation = store
        .claim_activation(&ActorActivationClaim::local_for(
            child.id.clone(),
            "run".into(),
            "owner".into(),
            now,
            Duration::minutes(10),
        ))
        .await
        .unwrap();
    let fence = activation.fence();
    store.start_activation(&fence, Utc::now()).await.unwrap();
    let owner = ChildActorRuntimeWrite::from_session(fence, &child).unwrap();
    (store, owner)
}

async fn publish(store: &SessionStoreV2, owner: &ChildActorRuntimeWrite) -> io::Result<()> {
    store
        .publish_child_actor_token(
            owner,
            Box::new(|validate| {
                validate()?; // Before the message
                validate() // Before the observer
            }),
        )
        .await
}

#[tokio::test]
async fn warm_checks_reject_supervisor_overlay_changes_and_broken_logs() -> io::Result<()> {
    let dir = watched_tempdir()?;
    let (store, owner) = setup(dir.path(), 2).await;
    store.flush_search_index().await;
    let root = store.sessions_root_dir().join(&owner.root_session_id);
    let path = root.join("session.json");
    let cache = new_cache();
    let first = read_blocking(&cache, path.clone(), Reader::ChildToken)?;
    let second = read_blocking(&cache, path.clone(), Reader::ChildToken)?;
    assert!(Arc::ptr_eq(&first, &second));
    let fields: Session = serde_json::from_slice(&first)?;
    assert!(fields.messages.is_empty());
    assert!(fields.supervisor_incarnation_id().is_some());
    assert_eq!(fields.supervisor_management.unwrap().revision, 1);

    publish(&store, &owner).await?;
    let side = root.join(crate::v2::RUNTIME_SIDECAR_FILE);
    let original = fs::read(&side)?;
    let mut changed: Session = serde_json::from_slice(&original)?;
    changed.supervisor_management = None;
    let between_sinks = side.clone();
    store
        .publish_child_actor_token(
            &owner,
            Box::new(move |validate| {
                validate()?;
                fs::write(between_sinks, serde_json::to_vec(&changed)?)?;
                assert!(validate().is_err(), "observer saw stale management");
                Ok(())
            }),
        )
        .await?;
    let mut changed: Session = serde_json::from_slice(&original)?;
    changed.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    fs::write(&side, serde_json::to_vec(&changed)?)?;
    assert!(publish(&store, &owner).await.is_err());
    fs::write(&side, original)?;
    publish(&store, &owner).await?;

    let log = fs::read_dir(&root)?
        .filter_map(Result::ok)
        .find(|e| crate::v2::history_log::is_log(&e.file_name().to_string_lossy()))
        .unwrap()
        .path();
    let mut bytes = fs::read(&log)?;
    bytes[0] ^= 1;
    fs::write(&log, bytes)?;
    assert!(publish(&store, &owner).await.is_err());
    assert!(read_token(&cache, &path).is_err());
    Ok(())
}

#[test]
fn durable_supervisor_projection_only_serves_unchanged_child_checks() -> io::Result<()> {
    static BUDGET: Semaphore = Semaphore::const_new(4 * 1024 * 1024);
    let path = Path::new("session.json");
    let cache = ProofCache::default();
    let mut main = Session::new(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID, "model");
    main.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    main.metadata.insert("data".into(), "x".repeat(330 * 1024));
    main.add_message(Message::user("private history"));
    let bytes = compact_main::serialize_main(&main)?;
    let read = |view| cache.read(path, bytes.clone(), &BUDGET, view);
    for view in [ProofView::Fields, ProofView::Snapshot] {
        assert_eq!(read(ProofView::CheckOnly)?.messages.len(), 1);
        let projected = read(ProofView::CheckOnly)?;
        assert_eq!(projected.authority_identity, main.authority_identity);
        assert!(projected.messages.is_empty());
        assert_eq!(read(view)?.messages[0].content, "private history");
    }

    let project = |s: &Session| project_for(&compact_main::serialize_main(s)?, Reader::ChildToken);
    assert!(project_for(&serde_json::to_vec(&main)?, Reader::ChildToken)?.is_none());
    assert!(project(&main)?.is_some());
    main.set_pending_question("id".into(), "tool".into(), "question".into(), vec![], true);
    assert!(project(&main)?.is_none());
    main.pending_question = None;
    main.metadata
        .insert("data".into(), "x".repeat(MAX_SUPERVISOR_CHECK_BYTES));
    assert!(project(&main)?.is_none());
    main.metadata.clear();
    main.authority_identity = SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::nil(),
    };
    assert!(project(&main)?.is_none());
    Ok(())
}

/// Run with cargo test --release -p bamboo-storage --lib supervisor_child_token_cost -- --ignored --nocapture
#[tokio::test]
#[ignore = "isolated benchmark for large Supervisor histories"]
async fn supervisor_child_token_cost() -> io::Result<()> {
    let dir = watched_tempdir()?;
    let (store, owner) = setup(dir.path(), 12 * 16).await;
    store.flush_search_index().await;
    publish(&store, &owner).await?;
    let mut times = Vec::new();
    for _ in 0..10 {
        let start = std::time::Instant::now();
        publish(&store, &owner).await?;
        times.push(start.elapsed().as_micros());
    }
    times.sort_unstable();
    println!("Supervisor 12 MiB + 330 KiB metadata, 10 tokens, four checks each, us {times:?}");
    Ok(())
}
