//! One real-store scenario shared by the fast unit owner and native TTL witness.
use super::*;

pub(super) const ROOT: &str = "named-parent-outcome-root";
pub(super) const WAIT: Duration = Duration::from_secs(10);

pub(super) struct Fixture {
    pub(super) a: Arc<SessionStoreV2>,
    pub(super) b: Arc<SessionStoreV2>,
    pub(super) host_a: SessionRepository,
    pub(super) host_b: SessionRepository,
    pub(super) root: Session,
    temp: tempfile::TempDir,
}

impl Fixture {
    pub(super) async fn new() -> Self {
        Self::with_repositories(repository).await
    }

    pub(super) async fn with_repositories(
        make: impl Fn(Arc<SessionStoreV2>) -> SessionRepository,
    ) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let a = Arc::new(SessionStoreV2::new(temp.path().into()).await.unwrap());
        let mut root = Session::new(ROOT, "controlled-parent-model");
        root.add_message(Message::user("original parent transcript"));
        a.save_session(&root).await.unwrap();
        let b = Arc::new(SessionStoreV2::new(temp.path().into()).await.unwrap());
        let host_a = make(a.clone()).with_root_actor_directory(a.clone());
        let host_b = make(b.clone()).with_root_actor_directory(b.clone());
        Self {
            a,
            b,
            host_a,
            host_b,
            root,
            temp,
        }
    }

    pub(super) async fn bind(
        &self,
        host: &SessionRepository,
        run: &str,
    ) -> RootActorExecutionBinding {
        tokio::time::timeout(WAIT, host.bind_root_actor_execution(&self.root, run))
            .await
            .expect("actual repository claim/start completes")
            .unwrap()
            .expect("persisted ordinary Root receives its execution capability")
    }

    pub(super) async fn current(&self) -> ActorActivation {
        self.a
            .inspect_actor(ROOT)
            .await
            .unwrap()
            .activation
            .unwrap()
    }

    pub(super) fn main_bytes(&self) -> Vec<u8> {
        std::fs::read(
            self.temp
                .path()
                .join("sessions")
                .join(ROOT)
                .join("session.json"),
        )
        .unwrap()
    }

    pub(super) async fn assert_marker(&self, host: &SessionRepository, marker: &str) {
        let canonical = self.a.load_session(ROOT).await.unwrap().unwrap();
        let cached = read_cached_session(host.cache(), ROOT).expect("actual Host cache published");
        assert_eq!(count(&canonical, marker), 1);
        assert_eq!(count(&cached, marker), 1);
        assert_eq!(
            serde_json::to_value(&canonical.messages).unwrap(),
            serde_json::to_value(&cached.messages).unwrap()
        );
    }
}

pub(super) fn repository(store: Arc<SessionStoreV2>) -> SessionRepository {
    SessionRepository::new(
        Arc::default(),
        store.clone(),
        Arc::new(LockedSessionStore::new(store)),
    )
}

pub(super) fn count(session: &Session, marker: &str) -> usize {
    session
        .messages
        .iter()
        .filter(|message| message.content == marker)
        .count()
}

pub(super) fn cache_value(host: &SessionRepository) -> serde_json::Value {
    serde_json::to_value(read_cached_session(host.cache(), ROOT)).unwrap()
}

pub(super) async fn commit(host: &SessionRepository, marker: &str) -> io::Result<()> {
    let marker = marker.to_owned();
    let cache = host.cache().clone();
    let result = host
        .persistence()
        .mutate_runtime_session_and_publish(
            ROOT,
            || None,
            move |session| {
                session.add_message(Message::assistant(marker, None));
                Ok::<_, ()>(())
            },
            move |saved| {
                cache.insert(
                    saved.id.clone(),
                    Arc::new(SessionSnapshot::new(saved.clone())),
                );
            },
        )
        .await?;
    match result {
        Ok(Some(_)) => Ok(()),
        _ => Err(io::Error::other(
            "parent-outcome CAS did not confirm a snapshot",
        )),
    }
}

pub(super) async fn finish(mut binding: RootActorExecutionBinding) {
    binding
        .directory
        .finish_activation(
            &binding.owner.fence,
            Utc::now(),
            ActorActivationFinish::Succeeded,
        )
        .await
        .unwrap();
    binding.disarm_abandonment();
}

pub(super) async fn assert_stale_runtime_is_fenced(f: Fixture, expected_lease: Duration) {
    let claim_before = Utc::now();
    let binding_a = f.bind(&f.host_a, "provider-a").await;
    let claim_after = Utc::now();
    assert_eq!(binding_a.lease_duration, expected_lease);
    let initial = f.current().await;
    let duration = chrono::Duration::from_std(expected_lease).unwrap();
    assert_eq!(
        binding_a.initial_lease_expires_at,
        Some(initial.lease_expires_at)
    );
    assert!(initial.lease_expires_at >= claim_before + duration);
    assert!(initial.lease_expires_at <= claim_after + duration);
    let owner_a = binding_a.persistence.root_actor_writer().unwrap();
    assert_eq!(owner_a.fence, binding_a.owner.fence);
    let route = f.host_a.downgrade_parent_outcome_route();
    // Share the Host route, not the V2 store, LockedSessionStore or cache.
    // B's actual bind replaces the registry's pointer to the surviving A.
    let host_b = route.rebind(f.host_b.clone()).unwrap();
    let host_a = f.host_a.clone();
    let old_candidate = f.root.clone();
    let (ready_tx, ready_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let old = tokio::spawn(with_root_actor_tool_writer(
        Some(owner_a.clone()),
        async move {
            let captured = host_a.bind_parent_outcome_writer(ROOT).await.unwrap();
            commit(captured.repository(), "A_BEFORE_RECLAIM")
                .await
                .unwrap();
            let private_before = cache_value(captured.repository());
            ready_tx.send(()).unwrap();
            release_rx.await.unwrap();
            let origin = root_actor_tool_writer().unwrap().unwrap();
            assert_eq!(origin.fence, binding_a.owner.fence);
            // Lookup may reject A early or return A's immutable capability.
            // It must not remint Host authority or borrow B's capability.
            if let Ok(fresh) = host_a.bind_parent_outcome_writer(ROOT).await {
                assert_eq!(
                    fresh.repository().root_actor_writer().unwrap().fence,
                    origin.fence
                );
                let private_fresh = cache_value(fresh.repository());
                assert!(commit(fresh.repository(), "STALE_FRESH_LOOKUP")
                    .await
                    .is_err());
                assert_eq!(cache_value(fresh.repository()), private_fresh);
                fresh.finish().await.unwrap();
            }
            // A previously valid writer reaches the actual final persistence
            // boundary after B commits, and must be fenced there too.
            assert!(commit(captured.repository(), "STALE_CAPTURED_PARENT")
                .await
                .is_err());
            assert_eq!(cache_value(captured.repository()), private_before);
            let mut old_candidate = old_candidate;
            old_candidate.add_message(Message::assistant("STALE_RUNTIME_CHECKPOINT", None));
            assert!(binding_a
                .persistence
                .save_runtime_session(&mut old_candidate)
                .await
                .is_err());
            captured.finish().await.unwrap(); // borrowed finish cannot finish B
        },
    ));
    tokio::time::timeout(WAIT, ready_rx).await.unwrap().unwrap();

    // Observe actual durable directory expiry; A and its original task survive.
    // Neither a mock clock nor a forged successor replaces this boundary.
    let barrier = f.current().await;
    assert_eq!(barrier.fence(), owner_a.fence);
    let expiry_window = (barrier.lease_expires_at - Utc::now())
        .to_std()
        .unwrap_or_default()
        + WAIT;
    tokio::time::timeout(expiry_window, async {
        loop {
            let current = f.current().await;
            assert_eq!(current.fence(), owner_a.fence);
            if current.lease_expires_at <= Utc::now() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("A's real lease expires while its task survives");
    assert!(!old.is_finished());
    let binding_b = f.bind(&host_b, "provider-b").await;
    assert_eq!(binding_b.lease_duration, expected_lease);
    assert!(binding_b.owner.fence.attempt > owner_a.fence.attempt);
    assert!(binding_b.owner.fence.lease_epoch > owner_a.fence.lease_epoch);
    let writer_b = host_b.bind_parent_outcome_writer(ROOT).await.unwrap();
    assert_eq!(
        writer_b.repository().root_actor_writer().unwrap().fence,
        binding_b.owner.fence
    );
    commit(writer_b.repository(), "B_CURRENT_PARENT")
        .await
        .unwrap();
    writer_b.finish().await.unwrap();
    f.assert_marker(&host_b, "B_CURRENT_PARENT").await;
    let main_before = f.main_bytes();
    let cache_a_before = cache_value(&f.host_a);
    let cache_b_before = cache_value(&host_b);
    release_tx.send(()).unwrap();
    tokio::time::timeout(WAIT, old).await.unwrap().unwrap();
    assert_eq!(f.main_bytes(), main_before);
    assert_eq!(cache_value(&f.host_a), cache_a_before);
    assert_eq!(cache_value(&host_b), cache_b_before);
    let current = f.current().await;
    assert_eq!(current.fence(), binding_b.owner.fence);
    assert_eq!(current.status, ActorActivationStatus::Running);
    finish(binding_b).await;
}
