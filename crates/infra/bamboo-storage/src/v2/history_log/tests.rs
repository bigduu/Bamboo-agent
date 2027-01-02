use super::*;
use crate::v2::{durable_atomic_write_blocking, DurableWritePhase, SessionStoreV2};
use bamboo_domain::{Message, Session, Storage};

#[test]
fn history_rows_reserve_space_for_assistant_reasoning() -> io::Result<()> {
    let mut session = Session::new("reasoning-rows", "model");
    for _ in 0..8 {
        session.add_message(Message::assistant_with_reasoning(
            "answer",
            None,
            Some("r".repeat(16 * 1024)),
        ));
    }
    let mut expected = Vec::new();
    for message in &session.messages {
        serde_json::to_writer(&mut expected, message)?;
        expected.push(b'\n');
    }
    let (_, rows) = encode_session(&mut session)?;
    assert_eq!(rows, expected);
    // These plain strings should fit the text estimate plus the usual envelope.
    assert!(rows.capacity() <= rows.len() + session.messages.len() * 256);
    Ok(())
}

#[test]
fn history_rows_reserve_space_for_parts_and_tool_arguments() -> io::Result<()> {
    use bamboo_domain::{ImageUrlRef, MessagePart, ToolCall};

    let text = "x".repeat(16 * 1024);
    let part = MessagePart::Text { text: text.clone() };
    let image = MessagePart::ImageUrl {
        image_url: ImageUrlRef {
            url: format!("data:image/png;base64,{text}"),
            detail: None,
        },
    };
    let call =
        |id| ToolCall::function(id, "Write", serde_json::json!({"content":text}).to_string());
    for message in [
        Message::user_with_parts("summary", vec![part]),
        Message::user_with_parts("summary", vec![image]),
        Message::assistant("", Some(vec![call("a"), call("b")])),
    ] {
        let mut session = Session::new("large-rows", "model");
        let mut expected = Vec::new();
        // With a power-of-two row count, repeated doubling can happen to fit.
        for _ in 0..13 {
            session.add_message(message.clone());
            serde_json::to_writer(&mut expected, &message)?;
            expected.push(b'\n');
        }
        let (_, rows) = encode_session(&mut session)?;
        assert_eq!(rows, expected);
        assert!(
            rows.capacity() <= rows.len() + session.messages.len() * 512,
            "used {} of {} bytes",
            rows.len(),
            rows.capacity()
        );
    }
    Ok(())
}

#[test]
fn escaped_rows_retained_after_excess_reservation() -> io::Result<()> {
    let mut session = Session::new("rows", "model");
    session.add_message(Message::user("a\"b\n".repeat(32 * 1024)));
    let (_, rows) = encode_session(&mut session)?;
    let budget = rows.len();
    let mut inflated = Vec::with_capacity(budget + 1);
    inflated.extend_from_slice(&rows);
    let retained = rows_for_cache(inflated, budget).expect("encoded rows fit the budget");
    assert_eq!(retained, rows);
    assert_eq!(retained.capacity(), budget);
    assert!(rows_for_cache(retained, budget - 1).is_none());
    Ok(())
}

#[test]
fn ordinary_row_allocations_keep_their_capacity() {
    let mut rows = Vec::with_capacity(128 * 1024);
    rows.resize(96 * 1024, b'x');
    let capacity = rows.capacity();
    let retained = rows_for_cache(rows, capacity).unwrap();
    assert_eq!(retained.capacity(), capacity);
    assert!(rows_for_cache(vec![0; 1024], capacity).is_none());
}

fn stream(main: &Path, kind: Stream) -> PathBuf {
    let bytes = fs::read(main).unwrap();
    let (_, raw) = fields(&bytes)
        .unwrap()
        .into_iter()
        .find(|(k, _)| *k == kind)
        .unwrap();
    kind.path(main, reference(raw).unwrap().unwrap().generation)
}

#[tokio::test]
async fn root_and_child_append_in_place_and_reopen_after_interrupted_tail() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().into()).await?;
    let root = Session::new("log-root", "model");
    let child = Session::new_child_of("log-child", &root, "model", "task");
    for mut session in [root, child] {
        session.add_message(Message::user("中文\r\nline2"));
        store.save_session(&session).await?;
        let main = store.session_json_path(&session.id).await.unwrap();
        assert!(!fs::read_to_string(&main)?.contains("line2"));
        let log = stream(&main, Stream::Messages);
        let initial = fs::read(&log)?;
        let (encoded, rows) = encode_session(&mut session)?;
        assert_eq!(rows, initial);
        assert_eq!(
            serde_json::from_slice::<bamboo_domain::Session>(&encoded)?
                .messages
                .len(),
            0
        );
        assert_eq!(
            cold_main::read(&main).await?,
            crate::v2::compact_main::serialize_main(&session)?
        );
        assert_eq!(initial.iter().filter(|&&b| b == b'\n').count(), 1);
        assert_eq!(
            serde_json::from_slice::<Message>(&initial)?.content,
            "中文\r\nline2"
        );
        #[cfg(unix)]
        let ino = std::os::unix::fs::MetadataExt::ino(&fs::metadata(&log)?);
        File::options()
            .append(true)
            .open(&log)?
            .write_all(b"{\"partial\":")?;
        let reopened = SessionStoreV2::new(home.path().into()).await?;
        let mut current = reopened.load_session(&session.id).await?.unwrap();
        assert_eq!(current.messages.len(), 1);
        current.add_message(Message::assistant("reply", None));
        reopened.save_session(&current).await?;
        assert_eq!(stream(&main, Stream::Messages), log);
        #[cfg(unix)]
        assert_eq!(
            ino,
            std::os::unix::fs::MetadataExt::ino(&fs::metadata(&log)?)
        );
        let data = fs::read(&log)?;
        assert!(data.starts_with(&initial));
        assert_eq!(
            serde_json::from_slice::<Message>(&data[initial.len()..])?.content,
            "reply"
        );
        assert_eq!(
            store
                .load_session(&session.id)
                .await?
                .unwrap()
                .messages
                .len(),
            2
        );
        let status = store.load_session_status(&session.id).await?;
        assert!(status.is_some());
        crate::v2::control_main::read(&main).await?;
        let mut corrupt = data.clone();
        let pos = memchr::memmem::find(&corrupt, b"reply").unwrap();
        corrupt[pos] = b'x';
        fs::write(&log, &corrupt)?;
        assert!(store.load_session(&session.id).await.is_err());
        assert!(store.load_session_status(&session.id).await.is_err());
        assert!(crate::v2::control_main::read(&main).await.is_err());
        fs::write(&log, &data[..data.len() - 1])?;
        assert!(store.load_session(&session.id).await.is_err());
        fs::write(&log, &data)?;
    }
    Ok(())
}

// Simulate the writer winning the interval between reading session.json and
// opening its JSONL generation. Only this temporary session participates.
struct Rotations {
    path: PathBuf,
    revisions: std::collections::VecDeque<Vec<u8>>,
}

static ROTATIONS: std::sync::Mutex<Option<Rotations>> = std::sync::Mutex::new(None);

pub(super) fn publish_next_revision(main: &Path) -> io::Result<()> {
    let next = ROTATIONS
        .lock()
        .unwrap()
        .as_mut()
        .filter(|rotation| rotation.path == main)
        .and_then(|rotation| rotation.revisions.pop_front());
    if let Some(bytes) = next {
        durable_atomic_write_blocking(main, &bytes, |_| Ok(()))?;
    }
    Ok(())
}

#[tokio::test]
async fn active_root_read_outlives_repeated_history_replacement() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().into()).await?;
    let mut root = Session::new("active-history", "model");
    root.add_message(Message::user("original"));
    store.save_session(&root).await?;
    let main = store.session_json_path(&root.id).await.unwrap();
    let mut revisions = std::collections::VecDeque::new();
    for i in 1..=4 {
        root.messages[0].content = format!("revision {i}");
        revisions.push_back(crate::v2::compact_main::serialize_main(&root)?);
    }
    // Model a writer holding the same session across the publications.
    let writer = store.acquire_session_maintenance_lock(&root.id).await?;
    let lock = store
        .session_write_locks
        .get(&root.id)
        .unwrap()
        .value()
        .clone();
    let owners = Arc::strong_count(&lock);
    *ROTATIONS.lock().unwrap() = Some(Rotations {
        path: main.clone(),
        revisions,
    });
    let mut read = Box::pin(store.load_session(&root.id));
    let limit = std::time::Duration::from_secs(10);
    tokio::time::timeout(
        limit,
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(read.as_mut(), cx).is_pending());
            if Arc::strong_count(&lock) > owners {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        }),
    )
    .await
    .expect("reader should wait for the same session's writer");
    assert!(ROTATIONS
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .revisions
        .is_empty());
    drop(lock);
    drop(writer);
    assert_eq!(read.await?.unwrap().messages[0].content, "revision 4");

    // A missing generation still referenced by Main must fail immediately,
    // even while a writer owns the session.
    let _writer = store.acquire_session_maintenance_lock(&root.id).await?;
    fs::remove_file(stream(&main, Stream::Messages))?;
    let error = tokio::time::timeout(limit, store.load_session(&root.id))
        .await
        .expect("stable damage must not wait for a writer")
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    Ok(())
}

#[test]
fn current_read_follows_retired_logs_but_rejects_broken_commits() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let main = dir.path().join("session.json");
    let write = |bytes: &[u8]| durable_atomic_write_blocking(&main, bytes, |_| Ok(()));
    let old = br#"{"messages":[{"n":1}],"provider_transcript":{"groups":[{"n":2}]},"cursor":1}"#;
    let new = br#"{"messages":[{"n":3}],"provider_transcript":{"groups":[{"n":4}]},"cursor":2}"#;
    write(old)?;
    let snapshot = cold_main::read_plain(&main, usize::MAX)?;
    let retired = stream(&main, Stream::Messages);
    // Complete publication between reading Main and opening its referenced rows.
    write(new)?;
    assert!(!retired.try_exists()?);
    assert_eq!(
        hydrate(&main, snapshot.clone(), usize::MAX)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(hydrate_current(&main, snapshot.clone(), usize::MAX)?, new);

    let current = stream(&main, Stream::Messages);
    fs::write(&current, b"{\"n\":9}\n")?;
    assert_eq!(
        hydrate_current(&main, snapshot, usize::MAX)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    fs::remove_file(current)?;
    assert_eq!(
        cold_main::read_blocking(&main, usize::MAX)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    Ok(())
}

#[test]
fn provider_rows_preserve_nested_arrays_and_original_spacing() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let main = dir.path().join("session.json");
    let snapshot = br#"{"extra":[1],"provider_transcript":{"groups" : [
  {"items":[{"text":"] , [ \"quoted\"","value":1e0}]},
  {"items":[[],{"after":true}]}
 ],"later":[0]},"messages":[ {"n":1} ],"last":[]}"#;
    durable_atomic_write_blocking(&main, snapshot, |_| Ok(()))?;
    assert_eq!(cold_main::read_blocking(&main, usize::MAX)?, snapshot);
    let physical = fs::read_to_string(stream(&main, Stream::Provider))?;
    assert_eq!(physical.lines().count(), 2);
    assert_eq!(
        serde_json::from_str::<String>(physical.lines().next().unwrap())?,
        "\n  {\"items\":[{\"text\":\"] , [ \\\"quoted\\\"\",\"value\":1e0}]}"
    );
    Ok(())
}

#[test]
fn preencoded_messages_and_provider_groups_round_trip_through_inline_append() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let main = dir.path().join("session.json");
    let initial = br#"{"messages":[],"provider_transcript":{"groups":[{"a":1}]}}"#;
    let next = br#"{"messages":[],"provider_transcript":{"groups":[{"a":1},{"b":2}]}}"#;
    let rows = b"{\"n\":1}\n".to_vec();
    let first = prepare_against(&main, initial, Some(rows.clone()), true, None)?;
    let update = prepare_against(&main, next, Some(rows), true, Some(&first.main))?;
    let expected = br#"{"messages":[{"n":1}],"provider_transcript":{"groups":[{"a":1},{"b":2}]}}"#;
    assert_eq!(hydrate(&main, update.main.clone(), usize::MAX)?, expected);
    assert!(update.created.is_empty());
    Ok(())
}

#[test]
fn empty_provider_groups_stay_inline_and_non_object_rows_are_rejected() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let main = dir.path().join("session.json");
    for groups in ["[ ]", "null", "[]"] {
        let snapshot = format!(r#"{{"provider_transcript":{{"groups":{groups}}}}}"#);
        let result = prepare(&main, snapshot.as_bytes())?;
        assert_eq!(result.main, snapshot.as_bytes());
        assert!(result.created.is_empty());
    }
    for groups in ["{}", "[null]", r#"[{"first":1},[2]]"#, r#"["{}"]"#] {
        let snapshot = format!(r#"{{"provider_transcript":{{"groups":{groups}}}}}"#);
        assert!(prepare(&main, snapshot.as_bytes()).is_err());
    }
    Ok(())
}

#[test]
fn inline_message_rows_preserve_nested_syntax_and_outer_whitespace() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let main = dir.path().join("session.json");
    let rows = [
        r#"
  {"text":"你好 ] , [ \"quoted\"","items":[[],[1e0]]} "#,
        r#"
  {"items":[{"n":-0.0}],"unknown":true}
 "#,
    ];
    let snapshot = format!(
        r#"{{"before":[],"messages" : [{}],"after":[1],"provider_transcript":{{"groups":[{{"b":2}}]}}}}"#,
        rows.join(",")
    );
    durable_atomic_write_blocking(&main, snapshot.as_bytes(), |_| Ok(()))?;
    assert_eq!(
        cold_main::read_blocking(&main, usize::MAX)?,
        snapshot.as_bytes()
    );
    let physical = fs::read_to_string(stream(&main, Stream::Messages))?;
    let fragments: Vec<String> = physical
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(fragments, rows);
    Ok(())
}

#[test]
fn only_preencoded_messages_require_a_literal_empty_array() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let main = dir.path().join("session.json");
    for snapshot in [r#"{}"#, r#"{"messages":null}"#, r#"{"messages":[ ]}"#] {
        let pending = prepare(&main, snapshot.as_bytes())?;
        assert_eq!(pending.main, snapshot.as_bytes());
        assert!(pending.created.is_empty());
        assert!(prepare_with_rows(&main, snapshot.as_bytes(), Some(vec![])).is_err());
    }
    let populated = br#"{"messages":[{"n":1}]}"#;
    assert!(prepare_with_rows(&main, populated, Some(b"{}\n".to_vec())).is_err());
    for invalid in [
        r#"{"messages":{}}"#,
        r#"{"messages":[null]}"#,
        r#"{"messages":[{},[]]}"#,
    ] {
        assert!(prepare(&main, invalid.as_bytes()).is_err());
    }
    Ok(())
}

#[test]
fn both_streams_commit_together_and_rotate_on_edits() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("session.json");
    let old = br#"{"messages":[{"n":1}],"provider_transcript":{"groups":[{"n":2}]},"cursor":1}"#;
    let new=br#"{"messages":[{"n":1},{"n":3}],"provider_transcript":{"groups":[{"n":2},{"n":4}]},"cursor":2}"#;
    let write = |bytes: &[u8], fail| {
        durable_atomic_write_blocking(&path, bytes, |phase| {
            if Some(phase) == fail {
                return Err(io::Error::other("injected"));
            }
            Ok(())
        })
    };
    let read = || cold_main::read_blocking(&path, usize::MAX);
    fs::write(&path, old)?;
    assert_eq!(read()?, old);
    write(old, None)?;
    let logs = [Stream::Messages, Stream::Provider].map(|k| stream(&path, k));
    let before = fs::read(&path)?;
    assert!(write(new, Some(DurableWritePhase::BeforeReplace)).is_err());
    assert_eq!(fs::read(&path)?, before);
    assert_eq!(read()?, old);
    for log in &logs {
        assert_eq!(fs::read_to_string(log)?.lines().count(), 1);
    }
    assert!(write(new, Some(DurableWritePhase::AfterReplace)).is_err());
    assert_eq!(read()?, new);
    for log in &logs {
        assert_eq!(fs::read_to_string(log)?.lines().count(), 2);
    }
    let edit = b"{\"messages\":[\n {\"added\":1e0}\n],\"provider_transcript\":{\"groups\":[]}}";
    assert!(write(edit, Some(DurableWritePhase::BeforeReplace)).is_err());
    assert_eq!(read()?, new);
    write(edit, None)?;
    assert_eq!(read()?, edit);
    assert!(logs.iter().all(|log| !log.exists()));
    assert!(cold_main::read_blocking(&path, 10).is_err());
    Ok(())
}

#[tokio::test]
async fn legacy_store_migrates_inline_session_and_deletes_its_history() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = crate::JsonlStorage::new(dir.path());
    let main = dir.path().join("legacy.json");
    let mut session = Session::new("legacy", "model");
    session.add_message(Message::user("old message"));
    fs::write(&main, serde_json::to_vec_pretty(&session)?)?;
    let mut loaded = store.load_session("legacy").await?.unwrap();
    loaded.add_message(Message::user("new message"));
    store.save_session(&loaded).await?;
    assert!(!fs::read_to_string(&main)?.contains("old message"));
    let log = stream(&main, Stream::Messages);
    assert_eq!(fs::read_to_string(&log)?.lines().count(), 2);
    assert_eq!(
        store.load_session("legacy").await?.unwrap().messages.len(),
        2
    );
    assert!(store.delete_session("legacy").await?);
    assert!(!main.exists() && !log.exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn rejects_links_to_other_histories() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let main = dir.path().join("session.json");
    let bytes = br#"{"messages":[{"id":1}]}"#;
    save_legacy(&main, bytes)?;
    let log = stream(&main, Stream::Messages);
    let outside = dir.path().join("unrelated");
    fs::rename(&log, &outside)?;
    std::os::unix::fs::symlink(&outside, &log)?;
    assert!(cold_main::read_blocking(&main, usize::MAX).is_err());
    assert!(save_legacy(&main, bytes).is_err());
    fs::remove_file(&log)?;
    fs::hard_link(&outside, &log)?;
    assert!(save_legacy(&main, bytes).is_err());
    assert_eq!(fs::read_to_string(&outside)?, "{\"id\":1}\n");
    Ok(())
}

#[tokio::test]
#[ignore = "large real Root append write volume"]
async fn jsonl_root_append_bytes() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().into()).await?;
    let mut session = Session::new("log-volume", "model");
    for mib in [1, 10, 35] {
        session.messages = vec![Message::user("r".repeat(mib * 1024 * 1024))];
        store.save_session(&session).await?;
        let main = store.session_json_path(&session.id).await.unwrap();
        let log = stream(&main, Stream::Messages);
        let initial = fs::metadata(&log)?.len();
        session.add_message(Message::assistant("short reply", None));
        store.save_session(&session).await?;
        assert_eq!(stream(&main, Stream::Messages), log);
        let added = fs::metadata(&log)?.len() - initial;
        let metadata = fs::metadata(&main)?.len();
        eprintln!("root_mib={mib} original_log={initial} added={added} manifest={metadata}");
        assert!(added < 1024 && metadata < 8192);
    }
    Ok(())
}

#[test]
fn unpublished_main_rolls_back_staged_history_and_never_publishes_search_revision() -> io::Result<()>
{
    use crate::v2::StagedReplacement;
    let dir = tempfile::tempdir()?;
    let main = dir.path().join("session.json");
    let revision = dir.path().join("search-revision");
    let old = br#"{"messages":[{"n":1}]}"#;
    let next = br#"{"messages":[{"n":1},{"n":2}]}"#;
    durable_atomic_write_blocking(&main, old, |_| Ok(()))?;
    fs::write(&revision, "old")?;
    let log = stream(&main, Stream::Messages);
    let initial = fs::read(&log)?;
    let previous_main = fs::read(&main)?;
    for reject in [false, true] {
        let pending = prepare(&main, next)?;
        let staged = StagedReplacement::prepare(&main, next, Some(pending))?;
        let search = StagedReplacement::prepare(&revision, b"new", None)?;
        assert!(fs::metadata(&log)?.len() > initial.len() as u64);
        assert_eq!(fs::read(&main)?, previous_main);
        assert_eq!(fs::read(&revision)?, b"old");
        if reject {
            let err = staged
                .publish(|_| Err(io::Error::other("stale lease")))
                .unwrap_err();
            assert_eq!(err.to_string(), "stale lease");
        } else {
            drop(staged);
        }
        drop(search);
        assert_eq!(fs::read(&log)?, initial);
        assert_eq!(fs::read(&main)?, previous_main);
        assert_eq!(fs::read(&revision)?, b"old");
        assert!(!fs::read_dir(dir.path())?.any(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains("durable.tmp")));
    }
    Ok(())
}

#[test]
fn inline_tail_stays_atomic_and_drains_on_rollover() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("session.json");
    let mut session = Session::new("tail", "model");
    session.add_message(Message::user("initial"));
    let encode = |s: &Session| crate::v2::compact_main::serialize_main(s);
    durable_atomic_write_blocking(&path, &encode(&session)?, |_| Ok(()))?;
    let log = stream(&path, Stream::Messages);
    let base = fs::read(&log)?;
    session.add_message(Message::assistant("suffix", None));
    let next = encode(&session)?;
    let pending = prepare_transaction(&path, &next, None, true)?;
    assert_eq!(fs::read(&log)?, base);
    let mut corrupt = pending.main.clone();
    corrupt[memchr::memmem::find(&pending.main, b"suffix").unwrap()] = b'X';
    assert!(hydrate(&path, corrupt, usize::MAX).is_err());
    assert!(hydrate(&path, pending.main.clone(), next.len() - 1).is_err());
    crate::v2::replace_blocking(&path, &next, Some(pending), |_| Ok(()))?;
    assert_eq!(cold_main::read_blocking(&path, usize::MAX)?, next);
    session.add_message(Message::user("a".repeat(MAX_TAIL)));
    let large = encode(&session)?;
    let pending = prepare_transaction(&path, &large, None, true)?;
    assert!(fs::metadata(&log)?.len() > base.len() as u64);
    drop(pending);
    assert_eq!(fs::read(&log)?, base);
    assert_eq!(cold_main::read_blocking(&path, usize::MAX)?, next);
    durable_atomic_write_blocking(&path, &large, |_| Ok(()))?;
    assert_eq!(cold_main::read_blocking(&path, usize::MAX)?, large);
    Ok(())
}

// Replace only this fixture's Main before open or between open and fstat on the linked
// runtime read. The reader already decoded the first generation's history.
#[cfg(unix)]
static LINKED_REPLACEMENT: std::sync::Mutex<Option<(PathBuf, Vec<u8>, bool)>> =
    std::sync::Mutex::new(None);

#[cfg(unix)]
pub(super) fn replace_open_main(path: &Path, opened: bool) -> io::Result<()> {
    let Some((_, bytes, _)) = LINKED_REPLACEMENT
        .lock()
        .unwrap()
        .take_if(|(main, _, phase)| main == path && *phase == opened)
    else {
        return Ok(());
    };
    durable_atomic_write_blocking(path, &bytes, |_| Ok(()))
}

#[cfg(unix)]
#[tokio::test]
async fn linked_runtime_replacement_restarts_the_whole_session_read() -> io::Result<()> {
    use crate::v2::{compact_main, joint_runtime, RUNTIME_SIDECAR_FILE};

    let home = tempfile::tempdir()?;
    let store = SessionStoreV2::new(home.path().into()).await?;
    let mut root = Session::new("linked-history", "model");
    root.add_message(Message::user("original"));
    let mut run = bamboo_domain::AgentRuntimeState::new("same-run");
    run.status = bamboo_domain::AgentStatusState::Running;
    root.agent_runtime_state = Some(run);
    root.metadata.insert("live-round".into(), "first".into());
    store.save_session(&root).await?;
    let main = store.session_json_path(&root.id).await.unwrap();
    let marker = joint_runtime::reference(&root)?.unwrap();
    fs::write(main.with_file_name(RUNTIME_SIDECAR_FILE), &marker)?;
    let initial = store.load_session(&root.id).await?.unwrap();
    assert_eq!(initial.metadata["live-round"], "first");
    assert_eq!(initial.messages[0].content, "original");

    root.messages[0].content = "replacement".into();
    root.metadata.insert("live-round".into(), "second".into());
    assert_eq!(joint_runtime::reference(&root)?.unwrap(), marker);
    *LINKED_REPLACEMENT.lock().unwrap() =
        Some((main.clone(), compact_main::serialize_main(&root)?, true));
    let read = store.load_session(&root.id).await;
    assert!(LINKED_REPLACEMENT.lock().unwrap().is_none());
    let loaded = read?.unwrap();
    assert_eq!(loaded.metadata["live-round"], "second");
    assert_eq!(loaded.messages[0].content, "replacement");

    root.messages[0].content = "third".into();
    root.metadata.insert("live-round".into(), "third".into());
    *LINKED_REPLACEMENT.lock().unwrap() =
        Some((main.clone(), compact_main::serialize_main(&root)?, false));
    let read = store.load_session(&root.id).await;
    assert!(LINKED_REPLACEMENT.lock().unwrap().is_none());
    let loaded = read?.unwrap();
    assert_eq!(loaded.metadata["live-round"], "third");
    assert_eq!(loaded.messages[0].content, "third");

    let link = main.with_extension("alias");
    fs::hard_link(&main, &link)?;
    let error = store.load_session(&root.id).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    fs::remove_file(link)?;

    let log = stream(&main, Stream::Messages);
    fs::write(log, b"broken")?;
    let error = store.load_session(&root.id).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    Ok(())
}
