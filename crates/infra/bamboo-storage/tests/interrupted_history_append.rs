use std::fs;

use bamboo_domain::{Message, Session};
use bamboo_storage::v3::SessionStoreV3;
use rusqlite::Connection;
use tempfile::tempdir;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn v2_interrupted_last_message_keeps_committed_history_writable() -> TestResult {
    use bamboo_domain::Storage;
    use bamboo_storage::SessionStoreV2;
    use std::io::Write;
    use std::os::unix::process::ExitStatusExt;
    use std::{env, path::PathBuf, process::Command};

    const DIR: &str = "BAMBOO_TEST_INTERRUPTED_APPEND_DIR";
    const CRASH: &str = "BAMBOO_TEST_INTERRUPTED_APPEND_CRASH";
    const ID: &str = "interrupted-append";
    const MARKER: &str = "uncommitted final message ";
    const TAIL: usize = 64 * 1024;

    fn last_message() -> Message {
        Message::user(format!("{MARKER}{}", "x".repeat(512 * 1024)))
    }

    fn message_log(main: &std::path::Path) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let manifest: serde_json::Value = serde_json::from_slice(&fs::read(main)?)?;
        let generation = manifest["messages"]["_bamboo_jsonl_v1"].as_str().unwrap();
        Ok(main.with_extension(format!("messages-{generation}.jsonl")))
    }

    if let Some(dir) = env::var_os(DIR) {
        let dir = PathBuf::from(dir);
        let store = SessionStoreV2::new(dir.clone()).await?;
        let mut session = store.load_session(ID).await?.unwrap();
        session.add_message(last_message());
        let main = dir.join("sessions").join(ID).join("session.json");
        let limit = fs::metadata(message_log(&main)?)?.len() + TAIL as u64;
        let limit = libc::rlimit {
            rlim_cur: limit,
            rlim_max: limit,
        };
        let action = if env::var_os(CRASH).is_some() {
            libc::SIG_DFL
        } else {
            libc::SIG_IGN
        };
        // Only this disposable writer is limited. The kernel cuts the real file
        // write short, then fails the next write or terminates the process.
        unsafe {
            let no_core = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            assert_eq!(libc::setrlimit(libc::RLIMIT_CORE, &no_core), 0);
            assert_ne!(libc::signal(libc::SIGXFSZ, action), libc::SIG_ERR);
            assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &limit), 0);
        }
        let error = store.save_session(&session).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EFBIG));
        return Ok(());
    }

    let dir = tempdir()?;
    let main = dir.path().join("sessions").join(ID).join("session.json");
    let mut session = Session::new(ID, "test");
    for i in 0..1401 {
        session.add_message(Message::user(format!("已保存 {i}")));
    }
    let store = SessionStoreV2::new(dir.path().into()).await?;
    store.save_session(&session).await?;
    drop(store);
    let manifest = fs::read(&main)?;
    let log = message_log(&main)?;
    let committed = fs::read(&log)?;

    for crash in [false, true] {
        let mut writer = Command::new(env::current_exe()?);
        writer
            .args([
                "--exact",
                "v2_interrupted_last_message_keeps_committed_history_writable",
            ])
            .env(DIR, dir.path())
            .env_remove(CRASH)
            .current_dir(dir.path());
        if crash {
            writer.env(CRASH, "1");
        }
        let output = writer.output()?;
        let actual = fs::read(&log)?;
        assert!(actual.starts_with(&committed));
        if crash {
            assert_eq!(output.status.signal(), Some(libc::SIGXFSZ));
            // SIGXFSZ can reach another thread after the writer has already
            // rolled back on macOS. In that case recreate the same partial
            // row so reopening always exercises recovery from a torn tail.
            if cfg!(target_os = "macos") && actual.len() == committed.len() {
                let row = serde_json::to_vec(&last_message())?;
                fs::OpenOptions::new()
                    .append(true)
                    .open(&log)?
                    .write_all(&row[..TAIL])?;
            }
            let bytes = fs::read(&log)?;
            let torn = &bytes[committed.len()..];
            assert_eq!(torn.len(), TAIL);
            assert!(torn.windows(MARKER.len()).any(|w| w == MARKER.as_bytes()));
            assert!(torn.ends_with(&[b'x'; 32]));
        } else {
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            assert_eq!(actual.len(), committed.len());
        }
        assert_eq!(fs::read(&main)?, manifest);
        let reopened = SessionStoreV2::new(dir.path().into()).await?;
        let loaded = reopened.load_session(ID).await?.unwrap();
        assert_eq!(
            serde_json::to_value(loaded.messages)?,
            serde_json::to_value(&session.messages)?
        );
    }

    let reopened = SessionStoreV2::new(dir.path().into()).await?;
    let mut next = reopened.load_session(ID).await?.unwrap();
    next.add_message(Message::user("重启后的完整消息"));
    reopened.save_session(&next).await?;
    assert_eq!(message_log(&main)?, log);
    let mut expected = committed;
    serde_json::to_writer(&mut expected, next.messages.last().unwrap())?;
    expected.push(b'\n');
    assert_eq!(fs::read(log)?, expected);
    drop(reopened);
    let reopened = SessionStoreV2::new(dir.path().into()).await?;
    assert_eq!(
        serde_json::to_value(reopened.load_session(ID).await?.unwrap().messages)?,
        serde_json::to_value(next.messages)?
    );
    Ok(())
}

#[test]
fn v3_torn_wal_tail_discards_only_the_uncommitted_append() -> TestResult {
    let dir = tempdir()?;
    let db = dir.path().join("history.sqlite");
    let wal = dir.path().join("history.sqlite-wal");
    let store = SessionStoreV3::open(&db)?;
    let mut session = Session::new("tail", "test");
    session.add_message(Message::user("in the checkpoint"));
    store.put(&session, None)?;
    let mut connection = Connection::open(&db)?;
    connection.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    let reader = connection.transaction()?;
    assert_eq!(
        reader.query_row("SELECT count(*) FROM messages", [], |row| row
            .get::<_, i64>(0))?,
        1
    );
    let checkpoint = fs::read(&db)?;

    let prior = Message::assistant("committed in the WAL", None);
    let last = Message::user("最后一条".repeat(4096));
    let mut observed = store.load_runtime(&session.id)?.unwrap();
    let before = store.append_message_batch(&observed, std::slice::from_ref(&prior))?;
    let committed_len = fs::metadata(&wal)?.len() as usize;
    observed.revision = before;
    let after = store.append_message_batch(&observed, std::slice::from_ref(&last))?;
    let bytes = fs::read(&wal)?;
    assert!(committed_len > 0 && bytes.len() > committed_len + 1);
    reader.commit()?;
    session.messages.push(prior);

    // Each fresh open rebuilds SQLite's WAL index from the bytes that survived.
    let middle = committed_len + (bytes.len() - committed_len) / 2;
    let mut damaged = bytes.clone();
    *damaged.last_mut().unwrap() ^= 1;
    let mut stray_tail = bytes.clone();
    stray_tail.extend_from_slice(&[0x01, 0x02]);
    for (surviving_wal, keeps_last) in [
        (&bytes[..committed_len], false),
        (&bytes[..middle], false),
        (&bytes[..bytes.len() - 1], false),
        (&damaged[..], false),
        (&bytes[..], true),
        (&stray_tail[..], true),
    ] {
        let copy = tempdir()?;
        let path = copy.path().join("history.sqlite");
        fs::write(&path, &checkpoint)?;
        fs::write(copy.path().join("history.sqlite-wal"), surviving_wal)?;
        let recovered = SessionStoreV3::open(&path)?;
        let loaded = recovered.load(&session.id)?.unwrap();
        let mut expected = session.messages.clone();
        let expected_revision = if keeps_last {
            expected.push(last.clone());
            after
        } else {
            before
        };
        assert_eq!(loaded.revision, expected_revision);
        assert_eq!(
            serde_json::to_value(loaded.session.messages)?,
            serde_json::to_value(&expected)?
        );

        let next = Message::user("next complete append");
        let runtime = recovered.load_runtime(&session.id)?.unwrap();
        recovered.append_message_batch(&runtime, std::slice::from_ref(&next))?;
        expected.push(next);
        drop(recovered);
        let reopened = SessionStoreV3::open(&path)?.load(&session.id)?.unwrap();
        assert_eq!(
            serde_json::to_value(reopened.session.messages)?,
            serde_json::to_value(expected)?
        );
    }
    Ok(())
}
