use super::*;
use crate::v2::SessionStoreV2;
use bamboo_domain::{Storage, DEFAULT_SUPERVISOR_SESSION_ID as ID};
use std::fs;

fn cached(store: &SessionStoreV2) -> Arc<Prefix> {
    store.supervisor_history.0.lock().unwrap().clone().unwrap()
}

async fn fixture(dir: &Path) -> io::Result<(SessionStoreV2, Session)> {
    let store = SessionStoreV2::for_test(dir).await;
    store.get_or_create_default_supervisor("model").await?;
    let mut session = store.load_session(ID).await?.unwrap();
    let mut archived = Message::user("旧记录\n".repeat(MIN_BYTES / 6));
    archived.compressed = true;
    archived.metadata = Some(serde_json::json!({"nested":[1, "二", true]}));
    session.add_message(archived);
    session.add_message(Message::assistant("original", None));
    store.save_session(&session).await?;
    assert_eq!(
        store.load_session(ID).await?.unwrap().messages,
        session.messages
    );
    assert!(store.supervisor_history.0.lock().unwrap().is_some());
    Ok((store, session))
}

#[tokio::test]
async fn repeated_reads_reuse_only_unchanged_messages_and_see_external_appends() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let (store, mut original) = fixture(home.path()).await?;
    let entry = cached(&store);
    let mut first = store.load_session(ID).await?.unwrap();
    first.messages[0].content.clear();
    assert_eq!(
        store.load_session(ID).await?.unwrap().messages,
        original.messages
    );

    let other = SessionStoreV2::for_test(home.path()).await;
    original.add_message(Message::user("new row"));
    original.add_message(Message::assistant("new answer", None));
    other.save_session(&original).await?;
    let mut latest = other.load_runtime_control_plane(ID).await?.unwrap();
    latest.metadata.insert("live".into(), "new".into());
    other.save_runtime_state(&latest).await?;
    let (a, b) = tokio::try_join!(store.load_session(ID), store.load_session(ID))?;
    for read in [a.unwrap(), b.unwrap()] {
        assert_eq!(read.messages, original.messages);
        assert_eq!(read.metadata["live"], "new");
    }
    assert!(Arc::ptr_eq(&entry, &cached(&store)));
    let admitted = store.load_execution_admission_snapshot(ID).await?.unwrap();
    assert_eq!(admitted.messages, original.messages);
    assert_eq!(admitted.metadata["live"], "new");

    let mut replacement = store.load_session(ID).await?.unwrap();
    replacement.messages[0].content.replace_range(..3, "新");
    other.save_session(&replacement).await?;
    let read = store.load_session(ID).await?.unwrap();
    assert_eq!(read.messages, replacement.messages);
    assert!(!Arc::ptr_eq(&entry, &cached(&store)));
    Ok(())
}

#[tokio::test]
async fn warmed_read_and_full_save_reject_damaged_rows_and_changed_authority() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let (store, session) = fixture(home.path()).await?;
    let dir = store.sessions_root_dir().join(ID);
    let entry = cached(&store);
    let log = dir.join(format!("session.messages-{}.jsonl", entry.generation));
    let original = fs::read(&log)?;
    let mut damaged = original.clone();
    damaged[memchr::memmem::find(&original, b"original").unwrap()] = b'x';
    fs::write(&log, &damaged)?;
    assert!(store.load_session(ID).await.is_err());
    assert!(store.load_execution_admission_snapshot(ID).await.is_err());
    assert!(store.save_session(&session).await.is_err());
    assert_eq!(fs::read(&log)?, damaged);
    fs::write(&log, original)?;

    let main = dir.join("session.json");
    let bytes = fs::read(&main)?;
    let mut changed = bytes.clone();
    let at = memchr::memmem::find(&bytes, ID.as_bytes()).unwrap();
    changed[at] = b'x';
    fs::write(&main, changed)?;
    assert!(store.load_session(ID).await.is_err());
    assert!(store.load_execution_admission_snapshot(ID).await.is_err());
    assert!(store.save_session(&session).await.is_err());
    let model = br#""model":"model""#;
    let pos = memchr::memmem::find(&bytes, model).unwrap();
    let mut malformed = bytes.clone();
    malformed.splice(pos..pos + model.len(), br#""model":[]"#.iter().copied());
    fs::write(&main, malformed)?;
    let error = store
        .load_execution_admission_snapshot(ID)
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "session_authority: invalid canonical session.json"
    );
    let error = store.save_session(&session).await.unwrap_err();
    let conflict = error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<bamboo_domain::SessionAuthorityConflict>())
        .expect("full saves retain the typed Root conflict");
    assert!(conflict
        .0
        .starts_with("Root context changed or unavailable: invalid canonical main: "));
    fs::write(&main, bytes)?;
    assert_eq!(
        store.load_session(ID).await?.unwrap().messages,
        session.messages
    );
    Ok(())
}

#[tokio::test]
async fn extend_after_large_appends_and_reject_an_invalid_suffix() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let (store, mut session) = fixture(home.path()).await?;
    let old = cached(&store);
    for _ in 0..4 {
        session.add_message(Message::user("x".repeat(MIN_BYTES / 2)));
        store.save_session(&session).await?;
        assert_eq!(
            store.load_session(ID).await?.unwrap().messages,
            session.messages
        );
    }
    let current = cached(&store);
    assert_eq!(old.generation, current.generation);
    assert!(current.messages.len() > old.messages.len());

    let path = store.sessions_root_dir().join(ID).join("session.json");
    let manifest = cold_main::read_plain(&path, usize::MAX)?;
    let mut snapshot = history_log::hydrate_snapshot(&path, manifest, usize::MAX)?;
    let (_, range) = snapshot.messages.as_mut().unwrap();
    let end = range.end - 1;
    let suffix = br#",{"role":42}"#;
    snapshot.bytes.splice(end..end, suffix.iter().copied());
    range.end += suffix.len();
    assert!(store
        .supervisor_history
        .decode(snapshot, parse_session)
        .is_err());
    assert_eq!(
        store.load_session(ID).await?.unwrap().messages,
        session.messages
    );
    Ok(())
}

#[test]
fn require_exact_generation_prefix_and_deterministic_canonical_rows() -> io::Result<()> {
    let generation = Uuid::new_v4();
    let messages = vec![Message::user("a".repeat(MIN_BYTES))];
    let bytes = serde_json::to_vec(&messages)?;
    let prefix = Prefix::capture(generation, &bytes, &messages).unwrap();
    assert_eq!(prefix.skip(generation, &bytes), Some(bytes.len() - 2));
    assert_eq!(prefix.skip(Uuid::new_v4(), &bytes), None);
    let mut changed = bytes.clone();
    changed[41] ^= 1;
    assert_eq!(prefix.skip(generation, &changed), None);

    for key in ["id", "created_at"] {
        let mut value = serde_json::to_value(&messages)?;
        value[0].as_object_mut().unwrap().remove(key);
        let legacy = serde_json::to_vec(&value)?;
        let decoded: Vec<Message> = serde_json::from_slice(&legacy)?;
        assert!(Prefix::capture(generation, &legacy, &decoded).is_none());
    }
    Ok(())
}

#[test]
fn limit_cached_text_message_count_and_nested_allocations() -> io::Result<()> {
    let id = Uuid::new_v4();
    let mut row = Message::user("x".repeat(MIN_BYTES));
    row.metadata = Some(serde_json::Value::Array(vec![
        serde_json::Value::Null;
        MAX_ITEMS + 1
    ]));
    let array = serde_json::to_vec(&[&row])?;
    assert!(Prefix::capture(id, &array, &[row]).is_none());
    let small = Message::user("x");
    assert!(Prefix::capture(
        id,
        &serde_json::to_vec(&[&small])?,
        std::slice::from_ref(&small)
    )
    .is_none());
    let many = vec![small; MAX_MESSAGES + 1];
    assert!(Prefix::capture(id, &serde_json::to_vec(&many)?, &many).is_none());
    let large = vec![Message::user("x".repeat(MAX_BYTES))];
    assert!(Prefix::capture(id, &serde_json::to_vec(&large)?, &large).is_none());
    Ok(())
}
