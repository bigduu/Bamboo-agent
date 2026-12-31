use super::*;
use crate::memory_store::{ExposedLesson, LessonExposure, SectionId};
use bamboo_domain::{Message, ProjectId};
use sha2::{Digest, Sha256};

fn host(tmp: &tempfile::TempDir) -> MemoryStore {
    MemoryStore::new(tmp.path().join("jiandu"))
        .with_plugin_home(tmp.path().join("bamboo"), Default::default())
        .for_project(&ProjectId::parse("red").unwrap())
}

fn expose(host: &MemoryStore, generation: Option<&str>) -> (Session, String) {
    let mut session = Session::new("s", "model");
    session.set_project_id_meta("red");
    let input = Message::user("private input");
    let reply = Message::assistant("private answer", None);
    host.record_lesson_exposure(LessonExposure {
        session_id: session.id.clone(),
        session_birth: session.created_at,
        input_id: input.id.clone(),
        reply_id: reply.id.clone(),
        input_sha256: Sha256::digest(input.content.as_bytes()).into(),
        reply_sha256: Sha256::digest(reply.content.as_bytes()).into(),
        round_id: "round".into(),
        project_id: session.project_id_meta(),
        section_id: None,
        items: ["A", "B"]
            .into_iter()
            .map(|id| ExposedLesson {
                lesson_id: id.into(),
                title: "secret title".into(),
                generation: generation.map(String::from),
                scope: MemoryScope::Project,
            })
            .collect(),
    });
    session.add_message(input);
    session.add_message(reply.clone());
    (session, reply.id)
}

fn lessons(generation: Option<&str>) -> Vec<Lesson> {
    ["A", "B"]
        .into_iter()
        .map(|id| Lesson {
            id: id.into(),
            title: "t".into(),
            content: "c".into(),
            generation: generation.map(String::from),
            score: 1.0,
            scope: MemoryScope::Project,
        })
        .collect()
}

#[tokio::test]
async fn legacy_is_temporary_only_and_next_input_includes_every_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let store = host(&tmp);
    let (mut session, reply) = expose(&store, None);
    let items = store.corrections_for_reply(&session, &reply).await.unwrap();
    assert_eq!(items.len(), 2);
    assert!(!items[0].can_withdraw);
    assert!(items[0].can_skip);
    let mut later = session.clone();
    later.add_message(Message::assistant("newer reply", None));
    assert!(!store.corrections_for_reply(&later, &reply).await.unwrap()[0].can_skip);
    assert!(store
        .apply_correction(&later, &reply, &items[0].target, CorrectionAction::Once)
        .await
        .is_err());
    let token = &items[0].target;
    assert_eq!(
        store
            .apply_correction(&session, &reply, token, CorrectionAction::Withdraw)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::Unsupported
    );
    for _ in 0..2 {
        assert_eq!(
            store
                .apply_correction(&session, &reply, token, CorrectionAction::Once)
                .await
                .unwrap(),
            CorrectionStatus::Once
        );
    }
    let visible = |session: &Session| {
        let mut list = lessons(None);
        store.filter_once(session, &mut list).unwrap();
        list.into_iter().map(|l| l.id).collect::<Vec<_>>()
    };
    assert_eq!(visible(&session), ["A", "B"]);
    session.add_message(Message::user("next"));
    assert!(store
        .skipped_for_input(&session, MemoryScope::Project, "A", "generation")
        .unwrap());
    assert!(!store
        .skipped_for_input(&session, MemoryScope::Project, "B", "generation")
        .unwrap());
    for _ in 0..2 {
        assert_eq!(visible(&session), ["B"]);
    }
    assert!(store
        .apply_correction(&session, &reply, token, CorrectionAction::Once)
        .await
        .is_err());
    let mut replaced = session.clone();
    replaced.messages.pop();
    replaced.add_message(Message::user("replacement"));
    assert_eq!(visible(&replaced), ["A", "B"]);
    let mut reborn = session.clone();
    reborn.created_at += chrono::Duration::seconds(1);
    assert_eq!(visible(&reborn), ["A", "B"]);
    session.add_message(Message::user("third"));
    assert_eq!(visible(&session), ["A", "B"]);
    assert!(!store.outbox().exists());
}

#[tokio::test]
async fn forged_target_or_changed_binding_never_authorizes_a_write() {
    let tmp = tempfile::tempdir().unwrap();
    let store = host(&tmp);
    let (session, reply) = expose(&store, Some("secret-generation"));
    let items = store.corrections_for_reply(&session, &reply).await.unwrap();
    assert_eq!(items.len(), 2);
    assert!(items[0].can_withdraw);
    assert!(!serde_json::to_string(&items)
        .unwrap()
        .contains("secret-generation"));
    assert!(store
        .apply_correction(&session, &reply, "A", CorrectionAction::Withdraw)
        .await
        .is_err());
    let project = ProjectId::parse("red").unwrap();
    for other in [
        store.for_project(&ProjectId::parse("blue").unwrap()),
        store.for_section(&project, &SectionId::parse("other").unwrap()),
    ] {
        assert!(other
            .apply_correction(
                &session,
                &reply,
                &items[0].target,
                CorrectionAction::Withdraw
            )
            .await
            .is_err());
    }
    let mut edited = session.clone();
    edited.messages[1].content.push('!');
    assert!(store
        .apply_correction(
            &edited,
            &reply,
            &items[0].target,
            CorrectionAction::Withdraw
        )
        .await
        .is_err());
    assert!(!store.outbox().exists());
}

#[tokio::test]
async fn pending_restarts_with_exact_event_and_suppresses_only_original_claim() {
    let tmp = tempfile::tempdir().unwrap();
    let store = host(&tmp);
    let (session, reply) = expose(&store, Some("captured"));
    let items = store.corrections_for_reply(&session, &reply).await.unwrap();
    let item = &items[0];
    let blocked = store.store.block_exchanges().await;
    let result = store
        .apply_correction(&session, &reply, &item.target, CorrectionAction::Withdraw)
        .await
        .unwrap();
    assert_eq!(result, CorrectionStatus::Pending);
    let waiting = store.delivery(item).unwrap().unwrap();
    assert_eq!(
        store.withdraw(item).await.unwrap(),
        CorrectionStatus::Pending
    );
    assert!(waiting.same_channel(&store.delivery(item).unwrap().unwrap()));
    drop(blocked);
    let bytes =
        std::fs::read_to_string(store.outbox().join(format!("{}.json", item.target))).unwrap();
    for secret in ["private input", "private answer", "secret title"] {
        assert!(!bytes.contains(secret));
    }
    let restarted = host(&tmp);
    let retry = restarted
        .corrections_for_reply(&session, &reply)
        .await
        .unwrap();
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].target, item.target);
    assert!(retry[0].pending);
    assert!(!retry[0].can_skip);
    assert_eq!(retry[0].decision.generation.as_deref(), Some("captured"));
    for index in [0, 1] {
        let mut edited = session.clone();
        edited.messages[index].content_parts = Some(vec![bamboo_domain::MessagePart::Text {
            text: "new provider payload".into(),
        }]);
        assert!(restarted
            .corrections_for_reply(&edited, &reply)
            .await
            .unwrap()
            .is_empty());
        assert!(restarted
            .apply_correction(&edited, &reply, &item.target, CorrectionAction::Withdraw)
            .await
            .is_err());
    }
    let mut changed = session.clone();
    changed.messages[0].content.push('!');
    assert!(restarted
        .corrections_for_reply(&changed, &reply)
        .await
        .unwrap()
        .is_empty());
    for generation in [Some("captured"), None] {
        let filtered = restarted
            .filter_pending(MemoryScope::Project, lessons(generation))
            .await
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].id, "B");
    }
    assert_eq!(
        restarted
            .filter_pending(MemoryScope::Project, lessons(Some("recreated")))
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        restarted.model_suppressed_lessons(None).await.unwrap(),
        [(MemoryScope::Project, "A".to_owned())]
    );
    let other = restarted.for_project(&ProjectId::parse("blue").unwrap());
    assert!(other
        .model_suppressed_lessons(None)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        other
            .filter_pending(MemoryScope::Project, lessons(None))
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(restarted
        .record_feedback_guarded(
            MemoryScope::Project,
            "A",
            "captured",
            "old",
            Feedback::Verified
        )
        .await
        .is_err());
    assert!(restarted
        .apply_correction(&session, &reply, &item.target, CorrectionAction::Once)
        .await
        .is_err());
}

#[tokio::test]
async fn local_corruption_blocks_recall_and_new_feedback() {
    let tmp = tempfile::tempdir().unwrap();
    let store = host(&tmp);
    let (session, reply) = expose(&store, Some("captured"));
    let item = store
        .corrections_for_reply(&session, &reply)
        .await
        .unwrap()
        .remove(0);
    std::fs::create_dir_all(store.outbox()).unwrap();
    std::fs::write(store.outbox().join("torn.json"), "{").unwrap();
    assert!(store
        .filter_pending(MemoryScope::Project, lessons(None))
        .await
        .is_err());
    assert!(store
        .apply_correction(&session, &reply, &item.target, CorrectionAction::Withdraw)
        .await
        .is_err());
}

#[tokio::test]
#[ignore = "requires an isolated registry containing a verified generation-aware plugin"]
async fn signed_guarded_feedback() {
    use crate::memory_store::{Experience, LearningKind};
    let home = PathBuf::from(std::env::var_os("BAMBOO_B3_SIGNED_HOME").unwrap());
    let tmp = tempfile::tempdir().unwrap();
    let project = ProjectId::parse("red").unwrap();
    let open = || {
        MemoryStore::new(tmp.path().join("jiandu"))
            .with_plugin_home(home.clone(), Default::default())
            .for_project(&project)
    };
    let store = open();
    assert!(store.supports_guarded_feedback().await.unwrap());
    let scope = MemoryScope::Project;
    let proposal = store
        .reflect_guarded(
            scope,
            "seed",
            Experience {
                kind: LearningKind::Procedure,
                title: "A".into(),
                content: "Check the parser".into(),
                triggers: vec!["parser".into()],
            },
        )
        .await
        .unwrap();
    let id = proposal.reflection.id;
    store
        .record_feedback_guarded(
            scope,
            &id,
            &proposal.generation,
            "initial",
            Feedback::Confirmed,
        )
        .await
        .unwrap();
    let lesson = store
        .prompt_lessons(scope, "parser")
        .await
        .unwrap()
        .remove(0);
    assert!(serde_json::to_value(&lesson)
        .unwrap()
        .get("generation")
        .is_none());
    let generation = lesson.generation.unwrap();
    let legacy = store.recall_lessons(scope, "parser").await.unwrap();
    assert!(!serde_json::to_string(&legacy)
        .unwrap()
        .contains(&generation));
    let (session, reply) = expose(&store, Some(&generation));
    let mut receipt = store.lesson_exposure_for_reply(&session, &reply).unwrap();
    receipt.items[0].lesson_id = id.clone();
    store.record_lesson_exposure(receipt);
    let item = store
        .corrections_for_reply(&session, &reply)
        .await
        .unwrap()
        .remove(0);
    store.stage(&item).await.unwrap();
    let restarted = open();
    assert!(restarted
        .recall_lessons(scope, "parser")
        .await
        .unwrap()
        .is_empty());
    let blocked = restarted.store.block_exchanges().await;
    let result = restarted
        .apply_correction(&session, &reply, &item.target, CorrectionAction::Withdraw)
        .await
        .unwrap();
    assert_eq!(result, CorrectionStatus::Pending);
    let mut receipt = restarted.delivery(&item).unwrap().unwrap();
    assert!(receipt.same_channel(&restarted.delivery(&item).unwrap().unwrap()));
    drop(blocked);
    // The timed-out caller did not cancel the write. Rejoining the same
    // event returns the verified receipt and completes local reconciliation.
    let delivered = tokio::time::timeout(Duration::from_secs(60), async {
        receipt
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|v| *v)
    })
    .await
    .unwrap();
    assert!(delivered == Some(Delivery::Withdrawn));
    assert_eq!(restarted.pending().await.unwrap().len(), 1);
    assert_eq!(
        restarted
            .apply_correction(&session, &reply, &item.target, CorrectionAction::Withdraw)
            .await
            .unwrap(),
        CorrectionStatus::Withdrawn
    );
    assert!(restarted.pending().await.unwrap().is_empty());
    assert!(restarted
        .record_feedback_guarded(scope, &id, &generation, "late", Feedback::Confirmed)
        .await
        .is_err());
    assert!(open()
        .recall_lessons(scope, "parser")
        .await
        .unwrap()
        .is_empty());
    let reopened = store.read_lesson(scope, &id).await.unwrap();
    store
        .record_feedback_guarded(scope, &id, &reopened.generation, "new", Feedback::Confirmed)
        .await
        .unwrap();
    let stale = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match store
                .apply_correction(&session, &reply, &item.target, CorrectionAction::Withdraw)
                .await
            {
                Ok(CorrectionStatus::Pending) => continue,
                result => break result,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(stale.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    assert!(store.pending().await.unwrap().is_empty());
    assert_eq!(
        store.recall_lessons(scope, "parser").await.unwrap().len(),
        1
    );
}

#[cfg(unix)]
#[tokio::test]
async fn outbox_symlink_does_not_redirect_pending_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let store = host(&tmp);
    let (session, reply) = expose(&store, Some("captured"));
    let target = store
        .corrections_for_reply(&session, &reply)
        .await
        .unwrap()
        .remove(0)
        .target;
    let other = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(&store.store.home).unwrap();
    std::os::unix::fs::symlink(other.path(), store.outbox().parent().unwrap()).unwrap();
    assert!(store
        .apply_correction(&session, &reply, &target, CorrectionAction::Withdraw)
        .await
        .is_err());
    assert!(store
        .filter_pending(MemoryScope::Project, lessons(None))
        .await
        .is_err());
    assert!(other.path().read_dir().unwrap().next().is_none());
}
