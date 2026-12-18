use super::*;
use bamboo_domain::{FunctionCall, Storage, ToolCall};

fn fixture() -> Session {
    let mut session = Session::new("indexed-pages", "model");
    for n in 0..30 {
        let mut message = Message::user(format!("行 {n}: \"quoted\"\n{{payload}}"));
        message.compressed = n % 2 == 0;
        session.add_message(message);
    }
    session.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "batch".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Read".into(),
                arguments: "{}".into(),
            },
        }]),
    ));
    session.add_message(Message::system("inside tool group"));
    let mut hidden = Message::user("private".repeat(50_000));
    hidden.metadata = Some(serde_json::json!({"hidden_from_ui": true}));
    session.add_message(hidden);
    session.add_message(Message::tool_result("batch", "result"));
    for n in 33..45 {
        session.add_message(Message::user(format!("tail {n}")));
    }
    session
}

fn assert_page(actual: &SessionHistoryBefore, expected: &SessionHistoryBefore) {
    assert_eq!(
        actual.window.scope.created_at,
        expected.window.scope.created_at
    );
    assert_eq!(
        actual.window.scope.conversation_revision,
        expected.window.scope.conversation_revision
    );
    assert_eq!(
        actual.window.total_message_count,
        expected.window.total_message_count
    );
    assert_eq!(actual.window.metadata, expected.window.metadata);
    assert_eq!(
        serde_json::to_value(&actual.window.compression_events).unwrap(),
        serde_json::to_value(&expected.window.compression_events).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&actual.window.messages).unwrap(),
        serde_json::to_value(&expected.window.messages).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&actual.boundary).unwrap(),
        serde_json::to_value(&expected.boundary).unwrap()
    );
}

#[tokio::test]
async fn indexed_pages_match_visible_ordinals_and_only_cache_the_selected_bytes() -> io::Result<()>
{
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().to_owned()).await?;
    let source = fixture();
    store.save_session(&source).await?;
    let id = &source.id;
    let canonical = store.load_session(id).await?.unwrap();
    #[cfg(all(unix, not(target_os = "macos")))]
    tokio::time::sleep(std::time::Duration::from_millis(2050)).await;
    for (end, limit) in [
        (0, 10),
        (usize::MAX, 10),
        (15, 5),
        (31, 1),
        (32, 2),
        (33, 1),
        (35, 5),
        (42, 100),
    ] {
        let expected = SessionHistoryBefore::from_session(canonical.clone(), end, limit);
        let page = store
            .load_session_history_before(id, end, limit)
            .await?
            .unwrap();
        assert_page(&page, &expected);
    }
    let path = store.session_json_path(id).await?.unwrap();
    let version = file_version(&path).await.unwrap();
    if !version.can_cache_main() {
        assert!(INDEX.get(&(path, version)).is_none());
        return Ok(());
    }
    let index = INDEX
        .get(&(path, version))
        .flatten()
        .expect("used the offset index");
    let bytes = PAGES
        .get(&(index.cache_id, 10, 15))
        .expect("hot page bytes");
    assert!(bytes.len() < 8_192);
    // The tool group spans a 350 KB hidden message and takes the sparse read path.
    assert!(PAGES.get(&(index.cache_id, 30, 33)).is_none());
    Ok(())
}

#[test]
fn index_capacity_accounts_for_unlinked_main_bytes_only_while_pinned() -> io::Result<()> {
    // Charge a small index against the size of the largest supported Main.
    let home = tempfile::tempdir()?;
    let path = home.path().join("session.json");
    std::fs::write(&path, compact_main::serialize_main(&fixture())?)?;
    let mut file = File::open(&path)?;
    let mut version = opened_file_version(&file).unwrap();
    let index = HistoryIndex::build(&path, &mut file, version)?.unwrap();
    version.len = cold_main::MAX_ARCHIVE_MAIN_BYTES as u64;
    let key = (path, version);
    let weight = IndexWeight.weight(&key, &Some(index));
    assert_eq!(
        INDEX_BUDGET as u64 / weight,
        PINNED_MAIN_BUDGET / version.len
    );
    assert_eq!(IndexWeight.weight(&key, &None), (INDEX_BUDGET / 64) as u64);
    Ok(())
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn staged_page_rejects_an_in_place_change_even_with_an_identical_file_stamp() -> io::Result<()>
{
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().to_owned()).await?;
    let source = fixture();
    store.save_session(&source).await?;
    let path = store.session_json_path(&source.id).await?.unwrap();
    let (_, version, staged) = stage_page(path.clone(), 20, 5).await?.unwrap();
    let (_, _, peer) = stage_page(path.clone(), 20, 5).await?.unwrap();
    assert!(Arc::ptr_eq(&staged.index, &peer.index));
    assert!(staged.index.is_current(Some(version), version));

    // Corrupt a typed record outside the cached page using a same-length in-place write.
    let path = std::fs::read_dir(path.parent().unwrap())?
        .flatten()
        .find(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("session.messages-")
        })
        .unwrap()
        .path();
    let old = std::fs::read_to_string(&path)?;
    let broken = old.replacen("\"role\":\"user\"", "\"role\":\"xxxx\"", 1);
    assert_ne!(old, broken);
    assert_eq!(old.len(), broken.len());
    let mtime = std::fs::metadata(&path)?.modified()?;
    std::fs::write(&path, broken)?;
    File::options()
        .write(true)
        .open(&path)?
        .set_modified(mtime)?;
    // Both the original reader and later readers must detect the edit even on a coarse clock.
    assert!(!staged.index.is_current(Some(version), version));
    assert!(!peer.index.is_current(Some(version), version));
    assert!(store
        .load_session_history_before(&source.id, 20, 5)
        .await
        .is_err());
    Ok(())
}

#[tokio::test]
async fn old_pages_recheck_runtime_replacement_archive_and_lifetime() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().to_owned()).await?;
    let mut source = fixture();
    store.save_session(&source).await?;
    let id = source.id.clone();
    let path = store.session_json_path(&id).await?.unwrap();
    let read = || store.load_session_history_before(&id, 20, 5);
    let original = read().await?.unwrap();
    let mut control = store.load_runtime_control_plane(&id).await?.unwrap();
    control.metadata.insert("goal.state".into(), "fresh".into());
    store.save_runtime_state(&control).await?;
    assert_eq!(
        read().await?.unwrap().window.metadata["goal.state"],
        "fresh"
    );

    // Simulate another process replacing Main with an equally long file.
    let old_size = std::fs::metadata(&path)?.len();
    source.messages[18].content = source.messages[18].content.replace("18", "XX");
    let replaced = super::super::compact_main::serialize_main(&source)?;
    assert_eq!(replaced.len(), cold_main::read(&path).await?.len());
    super::super::durable_atomic_write(&path, &replaced).await?;
    assert_eq!(std::fs::metadata(&path)?.len(), old_size);
    let fresh = read().await?.unwrap();
    assert_ne!(
        fresh.window.messages[3].content,
        original.window.messages[3].content
    );
    assert_eq!(
        fresh.window.messages[3].content,
        source.messages[18].content
    );
    super::super::durable_atomic_write(&path, &cold_main::encode(&replaced)?).await?;
    assert_page(&read().await?.unwrap(), &fresh);
    super::super::durable_atomic_write(&path, &replaced).await?;
    assert_page(&read().await?.unwrap(), &fresh);

    let side = store.runtime_json_path(&id).await?.unwrap();
    let runtime = tokio::fs::read(&side).await?;
    tokio::fs::write(&side, b"bad runtime").await?;
    let err = read()
        .await
        .err()
        .expect("cached pages require current runtime authority");
    assert!(err
        .get_ref()
        .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>()));
    tokio::fs::write(&side, runtime).await?;
    store.delete_session(&id).await?;
    assert!(read().await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_readers_never_mix_occurrences_from_two_main_files() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let store = Arc::new(SessionStoreV2::new(home.path().to_owned()).await?);
    let mut source = Session::new("atomic-page-generation", "model");
    for _ in 0..160 {
        source.add_message(Message::user("old"));
    }
    store.save_session(&source).await?;
    let path = store.session_json_path(&source.id).await?.unwrap();
    let original = super::super::compact_main::serialize_main(&source)?;
    for msg in &mut source.messages {
        msg.content = "new".into();
    }
    let replacement = super::super::compact_main::serialize_main(&source)?;
    let barrier = Arc::new(tokio::sync::Barrier::new(5));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let store = store.clone();
        let barrier = barrier.clone();
        readers.push(tokio::spawn(async move {
            barrier.wait().await;
            for _ in 0..8 {
                let page = store
                    .load_session_history_before("atomic-page-generation", 140, 25)
                    .await?
                    .unwrap();
                let anchor = page.boundary.unwrap();
                assert_eq!(page.window.messages.len(), 25);
                assert!(page
                    .window
                    .messages
                    .iter()
                    .all(|m| m.content == anchor.content));
            }
            io::Result::Ok(())
        }));
    }
    barrier.wait().await;
    for i in 0..8 {
        let bytes = if i % 2 == 0 { &replacement } else { &original };
        super::super::durable_atomic_write(&path, bytes).await?;
    }
    for reader in readers {
        reader.await.unwrap()?;
    }
    Ok(())
}

#[tokio::test]
async fn a_malformed_message_outside_the_page_still_invalidates_main() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().to_owned()).await?;
    let source = fixture();
    store.save_session(&source).await?;
    let path = store.session_json_path(&source.id).await?.unwrap();
    let page = store
        .load_session_history_before(&source.id, 20, 5)
        .await?
        .unwrap();
    assert!(page.boundary.is_some());
    let raw = String::from_utf8(super::super::compact_main::serialize_main(&source)?).unwrap();
    let broken = raw.replacen("\"role\":\"user\"", "\"role\":\"invalid\"", 1);
    assert_ne!(broken, raw);
    super::super::durable_atomic_write(&path, broken.as_bytes()).await?;
    assert!(store
        .load_session_history_before(&source.id, 20, 5)
        .await
        .is_err());
    Ok(())
}
