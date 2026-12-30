use std::fs;

use bamboo_domain::{Message, Session, Storage, SupervisorReference};

use super::*;
use crate::v2::SessionStoreV2;

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod supervisor_child;

#[test]
fn projection_changes_only_payload_values_and_keeps_ambiguous_input_whole() {
    // Preserve field order, escaped keys, duplicate control fields, and bytes
    // that happen to look like transcript keys inside another object.
    let raw = br#"{"provider_transcript":{"large":true},"extra":{"messages":[3]},"id":"x","id":"y","m\u0065ssages":[{"text":"private"}]}"#;
    assert_eq!(
        projection(raw).unwrap(),
        br#"{"provider_transcript":[],"extra":{"messages":[3]},"id":"x","id":"y","m\u0065ssages":[]}"#
    );
    assert!(projection(br#"{"messages":[],"messages":[1]}"#).is_none());
    assert!(projection(br#"{"messages":[1],"pending_question":{"id":"one"}}"#).is_none());
    assert!(projection(br#"{"messages":[1],"pending_question":null}"#).is_some());
    let oversized = serde_json::json!({"metadata":{"large":"x".repeat(MAX_CONTROL_BYTES)}});
    assert!(projection(&serde_json::to_vec(&oversized).unwrap()).is_none());
}

// Cache residency is observable in these tests. Use the production budget,
// reader keys and real watchers, but keep unrelated suite traffic from
// evicting a generation between the fill and the assertion.
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[test]
fn unrelated_cache_pressure_cannot_evict_the_observed_generation() -> io::Result<()> {
    let home = watched_tempdir()?;
    let path = home.path().join("observed");
    let mut main = Session::new("pressure", "model");
    main.add_message(Message::user("private history"));
    let bytes = compact_main::serialize_main(&main)?;
    fs::write(&path, &bytes)?;
    let observed = new_cache();
    let first = read_blocking(&observed, path.clone(), Reader::ChildToken)?;

    let busy = new_cache();
    let other = read_blocking(&busy, path.clone(), Reader::ChildToken)?;
    assert!(!Arc::ptr_eq(&first, &other));
    let key = (path.clone(), Reader::ChildToken);
    let entry = busy.get(&key).unwrap();

    // Each key costs at least 1/64 of the budget. Reuse the entry to avoid
    // exhausting OS watches or issuing sibling notifications on Windows.
    for index in 0..80 {
        busy.insert(
            (home.path().join(index.to_string()), Reader::ChildToken),
            Arc::clone(&entry),
        );
    }
    assert!(!busy.is_empty() && busy.len() < 80);
    assert_eq!(observed.len(), 1);
    assert!(Arc::ptr_eq(
        &first,
        &read_blocking(&observed, path.clone(), Reader::ChildToken)?
    ));
    fs::write(&path, b"{")?;
    assert!(read_token(&observed, &path).is_err());
    Ok(())
}

#[tokio::test]
async fn readers_share_a_validated_generation_and_reject_same_size_corruption() -> io::Result<()> {
    let cache = Arc::new(new_cache());
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("session.json");
    let mut main = Session::new("shared", "model");
    main.add_message(Message::user("private transcript".repeat(1000)));
    let original = compact_main::serialize_main(&main)?;
    fs::write(&path, &original)?;
    #[cfg(all(unix, not(target_os = "macos")))]
    tokio::time::sleep(std::time::Duration::from_millis(2050)).await;
    let (a, b, c) = tokio::try_join!(
        read_control(&cache, &path),
        read_control(&cache, &path),
        read_control(&cache, &path)
    )?;
    if cfg!(target_os = "macos")
        || opened_file_version(&File::open(&path)?).is_some_and(|v| v.settled_for_control_cache())
    {
        assert!(Arc::ptr_eq(&a, &b) && Arc::ptr_eq(&b, &c));
        assert!(a.len() < original.len());
    }

    let mut broken = original.clone();
    *broken.last_mut().unwrap() = b']';
    let mtime = fs::metadata(&path)?.modified()?;
    fs::write(&path, &broken)?;
    File::options()
        .write(true)
        .open(&path)?
        .set_modified(mtime)?;
    assert_eq!(
        read_control(&cache, &path).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    fs::write(&path, &original)?;
    #[cfg(all(unix, not(target_os = "macos")))]
    tokio::time::sleep(std::time::Duration::from_millis(2050)).await;
    read_control(&cache, &path).await?;

    let next = temp.path().join("replacement");
    fs::write(&next, &broken)?;
    File::options()
        .write(true)
        .open(&next)?
        .set_modified(mtime)?;
    fs::rename(&next, &path)?;
    assert_eq!(
        read_control(&cache, &path).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    Ok(())
}

#[tokio::test]
async fn warmed_supervisor_queries_recheck_sidecars_recreation_and_full_history() -> io::Result<()>
{
    let temp = tempfile::tempdir()?;
    let store = SessionStoreV2::new(temp.path().to_owned()).await?;
    let caller = SupervisorReference::from(&store.get_or_create_default_supervisor("model").await?);
    let mut target = Session::new("target", "model");
    target.add_message(Message::user("original full history"));
    store.save_session(&target).await?;
    #[cfg(all(unix, not(target_os = "macos")))]
    tokio::time::sleep(std::time::Duration::from_millis(2050)).await;
    let old = store
        .inspect_supervisor_current_user_target(&caller, &target.id)
        .await?;
    assert!(
        store
            .inspect_supervisor_link(&caller, &target.id)
            .await?
            .authorized
    );
    let (history, _) = store
        .load_supervisor_current_user_bound_history(&caller, &old)
        .await?;
    assert_eq!(history.messages[0].content, "original full history");

    let sidecar = temp.path().join("sessions/target/runtime.json");
    let original = fs::read(&sidecar)?;
    let mut side: Session = serde_json::from_slice(&original)?;
    side.id = "different-target".into();
    fs::write(&sidecar, serde_json::to_vec(&side)?)?;
    assert!(store
        .inspect_supervisor_link(&caller, &target.id)
        .await
        .is_err());
    fs::write(sidecar, original)?;
    assert!(
        store
            .inspect_supervisor_link(&caller, &target.id)
            .await?
            .authorized
    );

    assert!(store.delete_session(&target.id).await?);
    assert!(store
        .inspect_supervisor_link(&caller, &target.id)
        .await
        .is_err());
    let new_target = store.recreate_root_session(&target.id, "model").await?;
    assert_ne!(target.created_at, new_target.created_at);
    assert!(store
        .load_supervisor_current_user_bound_history(&caller, &old)
        .await
        .is_err());
    assert!(
        store
            .inspect_supervisor_link(&caller, &target.id)
            .await?
            .authorized
    );
    Ok(())
}

// A container's temp directory may use overlayfs, where a writable mapping
// can evade a lease on the overlay inode. Use tmpfs for cache-hit fixtures.
// The mapped-write regression below also covers the default temp directory.
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
fn watched_tempdir() -> io::Result<tempfile::TempDir> {
    #[cfg(target_os = "linux")]
    if let Ok(home) = tempfile::tempdir_in("/dev/shm") {
        return Ok(home);
    }
    tempfile::tempdir()
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[test]
fn a_change_stays_visible_to_every_reader() -> io::Result<()> {
    let temp = watched_tempdir()?;
    let path = temp.path().join("main");
    fs::write(&path, b"one")?;
    let file = File::open(&path)?;
    let watch = ChangeWatch::start(&file).expect("installed file watch");
    assert!(watch.unchanged());
    fs::write(&path, b"two")?;
    assert!(!watch.unchanged());
    assert!(!watch.unchanged());
    Ok(())
}

#[tokio::test]
async fn archived_generations_verify_the_original_checksum() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("session.json");
    let mut main = Session::new("archived", "model");
    main.add_message(Message::user("private".repeat(1024)));
    let plain = compact_main::serialize_main(&main)?;
    let mut archived = cold_main::encode(&plain)?;
    fs::write(&path, &archived)?;
    let control: super::super::SessionControlPlane = serde_json::from_slice(&read(&path).await?)?;
    assert_eq!(control.session.id, main.id);
    assert!(control.session.messages.is_empty());
    let end = archived.len() - 1;
    archived[end] ^= 0x40;
    fs::write(&path, &archived)?;
    assert!(read(&path).await.is_err());
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[tokio::test]
async fn token_requires_a_typed_generation_even_after_control_cache_fill() -> io::Result<()> {
    let cache = Arc::new(new_cache());
    let temp = watched_tempdir()?;
    let path = temp.path().join("session.json");
    let mut main = Session::new("typed", "model");
    main.add_message(Message::user("private content"));
    let original = compact_main::serialize_main(&main)?;
    // Valid JSON with a malformed message is enough for a control projection,
    // never enough to pass the full Child proof.
    let raw = String::from_utf8(original.clone()).unwrap();
    let invalid = raw.replacen("\"private content\"", "123", 1);
    assert_ne!(raw, invalid);
    fs::write(&path, invalid)?;
    let control = read_control(&cache, &path).await?;
    // Ordinary readers may skip projection on fresh or non-cacheable files.
    if cfg!(target_os = "macos") || control.as_slice() != fs::read(&path)? {
        assert!(serde_json::from_slice::<Session>(&control)?
            .messages
            .is_empty());
    }
    assert!(read_token(&cache, &path).is_err());

    fs::write(&path, cold_main::encode(&original)?)?;
    let a = read_blocking(&cache, path.clone(), Reader::ChildToken)?;
    let b = read_blocking(&cache, path.clone(), Reader::ChildToken)?;
    assert!(Arc::ptr_eq(&a, &b));
    assert!(serde_json::from_slice::<Session>(&a)?.messages.is_empty());
    let replacement = temp.path().join("replacement");
    let mut broken = fs::read(&path)?;
    *broken.last_mut().unwrap() ^= 1;
    fs::write(&replacement, broken)?;
    fs::rename(&replacement, &path)?;
    assert!(read_token(&cache, &path).is_err());

    fs::write(&replacement, original)?;
    fs::remove_file(&path)?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&replacement, &path)?;
    #[cfg(windows)]
    if let Err(error) = std::os::windows::fs::symlink_file(&replacement, &path) {
        // A restricted Windows account may lack SeCreateSymbolicLinkPrivilege.
        if error.raw_os_error() == Some(1314) {
            return Ok(());
        }
        return Err(error);
    }
    assert!(read_token(&cache, &path).is_err());
    Ok(())
}

#[test]
fn token_projection_keeps_ambiguous_or_oversized_main_on_full_reads() -> io::Result<()> {
    let mut main = Session::new("fallback", "model");
    main.add_message(Message::user("history"));
    assert!(project_for(&serde_json::to_vec(&main)?, Reader::ChildToken)?.is_none());
    let project = |s: &Session| project_for(&compact_main::serialize_main(s)?, Reader::ChildToken);
    assert!(project(&main)?.is_some());
    main.set_pending_question("id".into(), "tool".into(), "question".into(), vec![], true);
    assert!(project(&main)?.is_none());
    main.pending_question = None;
    main.metadata
        .insert("huge".into(), "x".repeat(MAX_CONTROL_BYTES));
    assert!(project(&main)?.is_none());
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[test]
fn successive_token_checkpoints_release_previous_generations() -> io::Result<()> {
    let cache = new_cache();
    let home = watched_tempdir()?;
    let path = home.path().join("session.json");
    let key = (path.clone(), Reader::ChildToken);
    let mut main = Session::new("generations", "model");
    main.add_message(Message::user("history"));
    let mut previous = std::sync::Weak::<Entry>::new();
    for generation in 1..=12 {
        main.title = format!("generation {generation}");
        let replacement = home.path().join("next");
        fs::write(&replacement, compact_main::serialize_main(&main)?)?;
        fs::rename(replacement, &path)?;
        assert_eq!(read_token(&cache, &path)?.title, main.title);
        assert!(previous.upgrade().is_none());
        let current = cache.get(&key).unwrap();
        let bytes = read_blocking(&cache, path.clone(), Reader::ChildToken)?;
        assert!(Arc::ptr_eq(&current.bytes, &bytes));
        previous = Arc::downgrade(&current);
    }
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[test]
fn token_invalidates_same_size_edit_with_restored_mtime_for_all_readers() -> io::Result<()> {
    use std::io::Write;
    let cache = new_cache();
    let home = watched_tempdir()?;
    let path = home.path().join("session.json");
    let mut main = Session::new("watched", "model");
    main.add_message(Message::user("change me"));
    let bytes = compact_main::serialize_main(&main)?;
    fs::write(&path, &bytes)?;
    let mtime = fs::metadata(&path)?.modified()?;
    let first = read_blocking(&cache, path.clone(), Reader::ChildToken)?;
    assert!(Arc::ptr_eq(
        &first,
        &read_blocking(&cache, path.clone(), Reader::ChildToken)?
    ));
    let mut invalid = bytes;
    let index = invalid
        .windows(11)
        .position(|s| s == br#""change me""#)
        .unwrap();
    invalid[index..index + 11].copy_from_slice(b"12345678901");
    let mut writer = File::options().write(true).open(&path)?;
    writer.write_all(&invalid)?;
    writer.set_modified(mtime)?;
    assert!(read_token(&cache, &path).is_err());
    drop(writer);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| assert!(read_token(&cache, &path).is_err()));
        }
    });
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[test]
fn cached_token_allows_rename_delete_and_recreation() -> io::Result<()> {
    let cache = new_cache();
    let home = watched_tempdir()?;
    let path = home.path().join("session.json");
    let moved = home.path().join("moved");
    let mut main = Session::new("replace", "model");
    main.add_message(Message::user("private"));
    fs::write(&path, compact_main::serialize_main(&main)?)?;
    read_token(&cache, &path)?;
    let retained = cache.get(&(path.clone(), Reader::ChildToken)).unwrap();
    fs::rename(&path, &moved)?;
    fs::remove_file(moved)?;
    assert!(read_token(&cache, &path).is_err());
    main.title = "replacement".into();
    fs::write(&path, compact_main::serialize_main(&main)?)?;
    assert_eq!(read_token(&cache, &path)?.title, main.title);
    drop(retained);
    Ok(())
}

#[test]
fn missing_watch_keeps_complete_history_and_does_not_populate_token_cache() -> io::Result<()> {
    let cache = new_cache();
    let home = tempfile::tempdir()?;
    let path = home.path().join("session.json");
    let mut main = Session::new("unwatched", "model");
    main.add_message(Message::user("history"));
    let bytes = compact_main::serialize_main(&main)?;
    fs::write(&path, &bytes)?;
    let key = (path.clone(), Reader::ChildToken);
    let read = || read_with_watch(&cache, path.clone(), Reader::ChildToken, |_, _| None);
    assert_eq!(*read()?, bytes);
    assert!(cache.get(&key).is_none());
    fs::write(&path, b"{")?;
    assert!(read().is_err());
    assert!(cache.get(&key).is_none());
    Ok(())
}

#[cfg(windows)]
#[test]
fn windows_token_read_falls_back_for_hard_links_and_open_writers() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("session.json");
    let alias = home.path().join("alias");
    let mut main = Session::new("external", "model");
    main.add_message(Message::user("history"));
    let bytes = compact_main::serialize_main(&main)?;
    fs::write(&path, &bytes)?;
    fs::hard_link(&path, &alias)?;
    let cache = new_cache();
    let read = || read_blocking(&cache, path.clone(), Reader::ChildToken);
    assert_eq!(*read()?, bytes);
    fs::remove_file(alias)?;
    let writer = File::options().write(true).open(&path)?;
    assert_eq!(*read()?, bytes);
    drop(writer);
    assert!(read_token(&cache, &path)?.messages.is_empty());
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[test]
fn changed_permissions_invalidate_the_watched_generation() -> io::Result<()> {
    let cache = new_cache();
    let home = watched_tempdir()?;
    let path = home.path().join("session.json");
    fs::write(
        &path,
        compact_main::serialize_main(&Session::new("permissions", "model"))?,
    )?;
    read_token(&cache, &path)?;
    let cached = cache.get(&(path.clone(), Reader::ChildToken)).unwrap();
    let permissions = fs::metadata(&path)?.permissions();
    let mut readonly = permissions.clone();
    readonly.set_readonly(true);
    fs::set_permissions(&path, readonly)?;
    let invalidated = !cached.watch.unchanged();
    fs::set_permissions(&path, permissions)?;
    assert!(invalidated);
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn dirty_shared_mapping_cannot_hide_a_later_edit_from_token_readers() -> io::Result<()> {
    check_mapped_edit(tempfile::tempdir()?, false)?;
    check_mapped_edit(watched_tempdir()?, true)
}

#[cfg(target_os = "linux")]
fn check_mapped_edit(home: tempfile::TempDir, require_reuse: bool) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let cache = new_cache();
    let path = home.path().join("session.json");
    let mut main = Session::new("mapped", "model");
    main.add_message(Message::user("change me"));
    let bytes = compact_main::serialize_main(&main)?;
    let index = bytes
        .windows(11)
        .position(|s| s == br#""change me""#)
        .unwrap();
    fs::write(&path, &bytes)?;
    let writer = File::options().read(true).write(true).open(&path)?;
    // SAFETY: map exactly the regular file's size. No resize or concurrent
    // access occurs during this test, and both stores are in the same byte.
    let addr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            bytes.len(),
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            writer.as_raw_fd(),
            0,
        )
    };
    if addr == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    drop(writer);
    // SAFETY: index is within the live mapping. Dirty the page before fill.
    let byte = unsafe { addr.cast::<u8>().add(index) };
    // SAFETY: store the original opening quote through the writable mapping.
    unsafe { byte.write_volatile(b'"') };
    let first = read_token(&cache, &path)?;
    // SAFETY: same live mapping. Break the JSON after the initial proof.
    unsafe { byte.write_volatile(b'!') };
    let rejected = read_token(&cache, &path).is_err();
    // SAFETY: release the original mapping once, after the final access.
    assert_eq!(unsafe { libc::munmap(addr, bytes.len()) }, 0);
    assert!(rejected);
    assert_eq!(first.messages.len(), 1);
    assert!(cache.get(&(path.clone(), Reader::ChildToken)).is_none());
    fs::write(&path, bytes)?;
    let recovered = read_token(&cache, &path)?;
    assert_eq!(recovered.id, main.id);
    if require_reuse {
        assert!(recovered.messages.is_empty());
    }
    Ok(())
}

#[test]
fn durable_proofs_require_identical_fully_validated_content() -> io::Result<()> {
    static BUDGET: Semaphore = Semaphore::const_new(1024 * 1024);
    let cache = ProofCache::default();
    let path = Path::new("session.json");
    let read = |bytes: &[u8]| cache.read(path, bytes.to_vec(), &BUDGET, ProofView::Fields);
    let mut session = Session::new("proof", "model");
    session.add_message(Message::user("private history".repeat(8192)));
    let original = compact_main::serialize_main(&session)?;
    assert_eq!(read(&original)?.messages.len(), 1);
    assert!(read(&original)?.messages.is_empty());
    // A hot proof must never supply its control projection as the next
    // transaction's transcript. A snapshot refreshes the writer proof.
    let snapshot = cache.read(path, original.clone(), &BUDGET, ProofView::Snapshot)?;
    assert_eq!(snapshot.messages[0].content, session.messages[0].content);
    assert!(read(&original)?.messages.is_empty());
    assert_eq!(
        full_session(&original)?.messages[0].content,
        session.messages[0].content
    );

    // A syntactically valid, same-size edit inside a skipped field must still
    // fail the Session decoder even when the compact header is unchanged.
    let text = std::str::from_utf8(&original).unwrap();
    let payload = serde_json::to_string(&session.messages[0].content)?;
    let invalid = text.replacen(
        &payload,
        &format!("123{}", " ".repeat(payload.len() - 3)),
        1,
    );
    assert_ne!(invalid.as_bytes(), original);
    assert_eq!(invalid.len(), original.len());
    compact_main::validate_full_main(invalid.as_bytes())?;
    assert!(read(invalid.as_bytes()).is_err());
    assert!(read(invalid.as_bytes()).is_err());
    let invalid_header = text.replacen("proof", "other", 1);
    assert!(read(invalid_header.as_bytes()).is_err());
    assert_eq!(BUDGET.available_permits(), 1024 * 1024);

    session.title = "fresh".into();
    let replacement = compact_main::serialize_main(&session)?;
    assert_eq!(read(&replacement)?.title, "fresh");
    assert_eq!(read(&replacement)?.title, "fresh");
    assert!(BUDGET.available_permits() < 1024 * 1024);
    // A pending question can require the original tool result during
    // sidecar reconciliation, even if the new candidate cleared the prompt.
    session.set_pending_question(
        "call".into(),
        "tool".into(),
        "question".into(),
        vec![],
        true,
    );
    let pending = compact_main::serialize_main(&session)?;
    for _ in 0..2 {
        assert_eq!(read(&pending)?.messages.len(), 1);
    }
    session.pending_question = None;
    let legacy = serde_json::to_vec(&session)?;
    for _ in 0..2 {
        assert_eq!(read(&legacy)?.messages.len(), 1);
    }
    Ok(())
}

#[test]
fn proof_cache_is_writer_local_and_never_waits_for_capacity() -> io::Result<()> {
    static BUDGET: Semaphore = Semaphore::const_new(256 * 1024);
    let mut session = Session::new("budget", "model");
    session.add_message(Message::user("x".repeat(144 * 1024)));
    let bytes = compact_main::serialize_main(&session)?;
    let path = Path::new("session.json");
    let read = |cache: &ProofCache| cache.read(path, bytes.clone(), &BUDGET, ProofView::Fields);
    let first = ProofCache::default();
    let second = ProofCache::default();
    assert_eq!(read(&first)?.messages.len(), 1);
    assert!(read(&first.clone())?.messages.is_empty());
    assert_eq!(read(&second)?.messages.len(), 1);
    assert_eq!(read(&second)?.messages.len(), 1);
    drop(first);
    assert_eq!(BUDGET.available_permits(), 256 * 1024);
    assert_eq!(read(&second)?.messages.len(), 1);
    assert!(read(&second)?.messages.is_empty());
    Ok(())
}

#[test]
fn child_check_retains_physical_evidence_without_a_second_transcript() -> io::Result<()> {
    use crate::v2::{checkpoint_log, durable_atomic_write_blocking, history_log};
    static BUDGET: Semaphore = Semaphore::const_new(4 * 1024 * 1024);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("session.json");
    let mut session = Session::new("check-only", "model");
    session.add_message(Message::user("x".repeat(512 * 1024)));
    durable_atomic_write_blocking(&path, &compact_main::serialize_main(&session)?, |_| Ok(()))?;
    session.add_message(Message::assistant("new", None));
    let bytes = compact_main::serialize_main(&session)?;
    let (history, append) = checkpoint_log::prepare(&path, &bytes, None)?;
    append.unwrap().commit(history, |_| Ok(()))?;

    let cache = ProofCache::default();
    let read = |view| cache.read(&path, fs::read(&path)?, &BUDGET, view);
    assert_eq!(read(ProofView::CheckOnly)?.messages.len(), 2);
    let proof = cache.0.load_full().expect("checked framed Main");
    assert!(proof.snapshot().is_none());
    assert!(!proof.logs.is_empty());
    assert!(read(ProofView::CheckOnly)?.messages.is_empty());
    // A check-only hit must never authorize linked projections, nor become
    // an empty transcript when asked for an actual snapshot.
    assert!(cache
        .linked_fields(&path, &fs::read(&path)?, usize::MAX)
        .is_none());
    let log = fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .find(|e| history_log::is_log(&e.file_name().to_string_lossy()))
        .unwrap()
        .path();
    let mut physical = fs::read(&log)?;
    physical[0] ^= 1;
    fs::write(&log, &physical)?;
    assert!(read(ProofView::CheckOnly).is_err());
    physical[0] ^= 1;
    fs::write(&log, physical)?;
    drop(proof);
    assert_eq!(read(ProofView::CheckOnly)?.messages.len(), 2);
    let saved = read(ProofView::Snapshot)?;
    assert_eq!(saved.messages.len(), 2);
    assert_eq!(saved.messages[0].content, session.messages[0].content);
    assert_eq!(saved.messages[1].content, "new");
    Ok(())
}

#[test]
fn framed_proof_rechecks_main_and_jsonl_before_reusing_small_projections() -> io::Result<()> {
    use crate::v2::{checkpoint_log, durable_atomic_write_blocking, history_log};
    static BUDGET: Semaphore = Semaphore::const_new(1024 * 1024);
    static EMPTY: Semaphore = Semaphore::const_new(0);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("session.json");
    let mut session = Session::new("small-proof", "model");
    session
        .metadata
        .insert("stable".into(), "payload".repeat(500));
    session.add_message(Message::user("one"));
    durable_atomic_write_blocking(&path, &compact_main::serialize_main(&session)?, |_| Ok(()))?;
    let log = fs::read_dir(dir.path())?
        .filter_map(Result::ok)
        .find(|e| history_log::is_log(&e.file_name().to_string_lossy()))
        .unwrap()
        .path();
    let physical = fs::read(&log)?;
    let cache = ProofCache::default();
    let read = || cache.read(&path, fs::read(&path)?, &BUDGET, ProofView::Fields);
    let snapshot = || cache.read(&path, fs::read(&path)?, &BUDGET, ProofView::Snapshot);
    for n in 2..=3 {
        session.add_message(Message::assistant(format!("reply {n}"), None));
        let bytes = compact_main::serialize_main(&session)?;
        assert!(bytes.len() < 64 * 1024);
        let (history, append) = checkpoint_log::prepare(&path, &bytes, None)?;
        append.unwrap().commit(history, |_| Ok(()))?;
        let fresh = fs::read(&path)?;
        // prepare_against replaces inline messages with a JSONL reference.
        // Bound the physical manifest, independently of the input session.
        let manifest = checkpoint_log::decode_log(&fresh, 4 * 1024 * 1024)?;
        let bound = manifest.len();
        // A control read cannot populate a proof or use a different generation.
        assert!(cache.linked_fields(&path, &fresh, usize::MAX).is_none());
        assert_eq!(read()?.messages.len(), n);
        assert!(read()?.messages.is_empty());
        assert!(cache.linked_fields(&path, &fresh, bound - 1).is_none());
        let fields = cache
            .linked_fields(&path, &fresh, bound)
            .expect("the exact manifest limit admits this small history");
        assert_eq!(fields.id, session.id);
        assert!(fields.messages.is_empty());
        assert!(cache
            .linked_fields(&path, &fresh[..fresh.len() - 1], usize::MAX)
            .is_none());
        let mut copy = snapshot()?;
        assert_eq!(copy.messages.len(), n);
        copy.messages.clear();
        assert_eq!(
            snapshot()?.messages.last().unwrap().content,
            format!("reply {n}")
        );
        let uncached =
            ProofCache::default().read(&path, fs::read(&path)?, &EMPTY, ProofView::Fields)?;
        assert_eq!(uncached.messages.len(), n);
    }
    let mut changed = physical.clone();
    changed[0] ^= 1;
    fs::write(&log, &changed)?;
    assert!(cache
        .linked_fields(&path, &fs::read(&path)?, usize::MAX)
        .is_none());
    assert!(snapshot().is_err());
    assert!(read().is_err());
    fs::write(&log, &physical)?;
    assert_eq!(read()?.messages.len(), 3);
    assert!(read()?.messages.is_empty());
    let mut raw = fs::read(&path)?;
    *raw.last_mut().unwrap() ^= 1;
    fs::write(&path, &raw)?;
    assert!(snapshot().is_err());
    assert!(read().is_err());
    assert_eq!(BUDGET.available_permits(), 1024 * 1024);
    Ok(())
}

#[test]
fn concurrent_large_proofs_read_each_committed_prefix_once_per_view() -> io::Result<()> {
    use crate::v2::{durable_atomic_write_blocking, history_log::PREFIX_READS};
    use std::io::Write;

    // Independent writers share a budget for just over two transcripts.
    const LIMIT: usize = 5 * 1024 * 1024;
    static BUDGET: Semaphore = Semaphore::const_new(LIMIT);
    let home = tempfile::tempdir()?;
    let mut writers = Vec::new();
    for id in 0..4 {
        let directory = home.path().join(id.to_string());
        fs::create_dir(&directory)?;
        let path = directory.join("session.json");
        let mut session = Session::new(format!("writer-{id}"), "model");
        session.add_message(Message::user("long".repeat(512 * 1024)));
        session.add_message(Message::assistant("preserve", None));
        let bytes = compact_main::serialize_main(&session)?;
        durable_atomic_write_blocking(&path, &bytes, |_| Ok(()))?;
        let log = fs::read_dir(&directory)?
            .filter_map(Result::ok)
            .find(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("session.messages-")
            })
            .unwrap()
            .path();
        let cache = ProofCache::default();
        let raw = fs::read(&path)?;
        assert!(!raw.contains(&0));
        let initial = cache.read(&path, raw, &BUDGET, ProofView::Fields)?;
        assert_eq!(initial.messages.len(), 2);
        File::options()
            .append(true)
            .open(&log)?
            .write_all(b"torn")?;
        writers.push((cache, path, log));
    }
    PREFIX_READS.set((0, 0));
    let mut projected = 0;
    for (cache, path, _) in &writers {
        let snapshot = cache.read(path, fs::read(path)?, &BUDGET, ProofView::Snapshot)?;
        assert_eq!(snapshot.messages.len(), 2);
        assert_eq!(snapshot.messages[1].content, "preserve");
        let fields = cache.read(path, fs::read(path)?, &BUDGET, ProofView::Fields)?;
        projected += usize::from(fields.messages.is_empty());
    }
    let (cold, hot) = PREFIX_READS.get();
    eprintln!("four writers, two views each: cold={cold} hot={hot} projected={projected}");
    assert_eq!(cold + hot, 8);
    assert_eq!(projected, 4);
    assert_eq!(cold, 2);
    for (cache, path, log) in &writers {
        let raw = fs::read(log)?;
        let mut broken = raw.clone();
        let separator = memchr::memchr(b'\n', &raw).unwrap();
        broken[separator] = b',';
        let modified = fs::metadata(log)?.modified()?;
        fs::write(log, &broken)?;
        File::options()
            .write(true)
            .open(log)?
            .set_modified(modified)?;
        assert!(cache
            .read(path, fs::read(path)?, &BUDGET, ProofView::Fields)
            .is_err());
        fs::write(log, &raw)?;
        cache.read(path, fs::read(path)?, &BUDGET, ProofView::Fields)?;
        broken[separator] = b'\n';
        broken[128 * 1024] ^= 1;
        fs::write(log, &broken)?;
        assert!(cache
            .read(path, fs::read(path)?, &BUDGET, ProofView::Snapshot)
            .is_err());
    }
    drop(writers);
    assert_eq!(BUDGET.available_permits(), LIMIT);
    Ok(())
}

#[test]
fn shared_snapshot_checks_physical_rows_and_releases_its_permit() -> io::Result<()> {
    const LIMIT: usize = 1024 * 1024;
    static BUDGET: Semaphore = Semaphore::const_new(LIMIT);
    let home = tempfile::tempdir()?;
    let path = home.path().join("session.json");
    let mut session = Session::new("shared", "model");
    session.add_message(Message::user("x".repeat(128 * 1024)));
    session.add_message(Message::assistant("second", None));
    let bytes = compact_main::serialize_main(&session)?;
    crate::v2::durable_atomic_write_blocking(&path, &bytes, |_| Ok(()))?;
    let log = fs::read_dir(home.path())?
        .filter_map(Result::ok)
        .find(|f| {
            f.file_name()
                .to_string_lossy()
                .starts_with("session.messages-")
        })
        .unwrap();
    let mut rows = fs::read(log.path())?;
    let cache = ProofCache::default();
    cache.read(&path, fs::read(&path)?, &BUDGET, ProofView::Snapshot)?;
    let proof = cache.0.load_full().unwrap();
    let weak = Arc::downgrade(&proof);
    drop(cache);
    assert!(BUDGET.available_permits() < LIMIT);
    assert!(proof.matches_rows(0, &rows));
    assert!(!proof.matches_rows(1, &rows));
    assert!(!proof.matches_rows(0, &rows[1..]));
    let mut extended = rows.clone();
    extended.extend_from_slice(b"{}\n");
    assert!(!proof.matches_rows(0, &extended));
    let separator = memchr::memchr(b'\n', &rows).unwrap();
    let end = rows.len() - 1;
    for (index, replacement) in [(0, b'!'), (separator, b','), (end, b']')] {
        let saved = std::mem::replace(&mut rows[index], replacement);
        assert!(!proof.matches_rows(0, &rows));
        rows[index] = saved;
    }
    drop(proof);
    assert!(weak.upgrade().is_none());
    assert_eq!(BUDGET.available_permits(), LIMIT);

    // A dead weak entry must fall back to a fresh check of both the
    // stream and its commit. Reject an edit before rebuilding the proof.
    let reopened = ProofCache::default();
    let changed = std::mem::replace(&mut rows[separator], b',');
    fs::write(log.path(), &rows)?;
    assert!(reopened
        .read(&path, fs::read(&path)?, &BUDGET, ProofView::Snapshot)
        .is_err());
    rows[separator] = changed;
    fs::write(log.path(), rows)?;
    let restored = reopened.read(&path, fs::read(&path)?, &BUDGET, ProofView::Snapshot)?;
    assert!(restored.messages == session.messages);
    assert!(restored.provider_transcript == session.provider_transcript);
    Ok(())
}
