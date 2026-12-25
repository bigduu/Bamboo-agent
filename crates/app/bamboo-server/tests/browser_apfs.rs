//! Opt-in macOS integration test for the production shared Chromium profile.
//! Run with the command in browser-runtime/README.md. Only a fresh private
//! account is eligible. Ordinary tests never create or mount a disk image.
#![cfg(target_os = "macos")]

use actix_web::web;
use bamboo_memory::memory_store::MemoryStore;
use bamboo_server::{
    browser::{BrowserError, BrowserManager},
    handlers::agent::dev,
    AppState,
};
use serde_json::{json, Value};
use std::{
    fs::{self, File},
    io::Write,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const QUOTA: u64 = 384 * 1024 * 1024;
const CHAT: &str = "apfs-fixture";

/// Re-read the same OS-backed image, mount, quota and volume identity as reset.
/// A normal directory, another mounted device or a stale path must never be filled.
fn inspect(root: &Path) -> Value {
    let output = Command::new("node")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../browser-runtime/host.cjs"
        ))
        .arg("--storage-reset-inspect-v1")
        .arg(root)
        .output()
        .unwrap();
    assert!(output.status.success(), "native storage inspection failed");
    let receipt: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        receipt["kind"],
        "validated_mac_storage_reset_observation_v1"
    );
    assert_eq!(receipt["quotaBytes"], QUOTA);
    assert_eq!(receipt["imageBytes"], 512 * 1024 * 1024);
    assert_ne!(receipt["imageDevice"], receipt["mountDevice"]);
    receipt
}

fn mounted(root: &Path) -> PathBuf {
    root.join("browser-storage-v1/mounted")
}

fn fill(root: &Path, receipt: &Value) -> tempfile::NamedTempFile {
    assert_eq!(inspect(root), *receipt);
    let mut filler = tempfile::NamedTempFile::new_in(mounted(root).join("tmp")).unwrap();
    let file = filler.as_file_mut();
    assert_eq!(receipt["mountDevice"], file.metadata().unwrap().dev());
    assert_ne!(
        file.metadata().unwrap().dev(),
        root.metadata().unwrap().dev()
    );
    // Enforce a second byte limit independent of APFS. Never use a sparse file.
    let chunk = vec![0x55; 1024 * 1024];
    for _ in 0..384 {
        if let Err(error) = file.write_all(&chunk).and_then(|_| file.sync_data()) {
            assert!(
                matches!(error.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)),
                "{error}"
            );
            eprintln!(
                "APFS refused the synthetic fill after {} bytes ({error})",
                file.metadata().unwrap().len()
            );
            return filler;
        }
    }
    panic!("expected the account's APFS capacity limit");
}

async fn site() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut request = [0; 4096];
                if stream.read(&mut request).await.is_ok() {
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 4\r\nConnection: close\r\n\r\ntest").await;
                }
            });
        }
    });
    url
}

struct Page {
    chat: &'static str,
    guard: Value,
}

async fn open(browser: &BrowserManager, url: &str, chat: &'static str) -> Page {
    let opened = browser.open(chat).await.unwrap();
    assert_eq!(opened["profile_mode"], "shared");
    let page = browser
        .command(
            chat,
            "navigate",
            json!({"url":url,"expected_epoch":opened["page_epoch"]}),
        )
        .await
        .unwrap();
    Page {
        chat,
        guard: json!({"expected_epoch":page["page_epoch"],"expected_url":url}),
    }
}

async fn evaluate(browser: &BrowserManager, page: &Page, code: &str) -> Value {
    let mut args = page.guard.clone();
    args["code"] = json!(code);
    browser.eval(page.chat, args).await.unwrap()["value"].clone()
}

const SEED: &str = r#"(async () => {
    document.cookie = 'session=original; Path=/';
    localStorage.setItem('keep','original');
    const db = await new Promise((resolve,reject) => {
        const r = indexedDB.open('fixture',1);
        r.onupgradeneeded = () => r.result.createObjectStore('values');
        r.onsuccess = () => resolve(r.result);
        r.onerror = () => reject(r.error);
    });
    const tx = db.transaction('values','readwrite',{durability:'strict'});
    tx.objectStore('values').put('original','keep');
    await new Promise((resolve,reject) => { tx.oncomplete = resolve; tx.onabort = () => reject(tx.error); });
    db.close();
    return true;
})()"#;

const PROBE: &str = r#"(async () => {
    const db = await new Promise((resolve,reject) => {
        const r = indexedDB.open('fixture',1);
        r.onsuccess = () => resolve(r.result);
        r.onerror = () => reject(r.error);
    });
    const value = db.objectStoreNames.contains('values') ? await new Promise((resolve,reject) => {
        const r = db.transaction('values').objectStore('values').get('keep');
        r.onsuccess = () => resolve(r.result);
        r.onerror = () => reject(r.error);
    }) : null;
    db.close();
    return [document.cookie.split('; ').sort().join('; '), localStorage.getItem('keep'), value];
})()"#;

const WRITE_BLOB: &str = r#"(async () => {
    const db = await new Promise((resolve,reject) => {
        const r = indexedDB.open('fixture',1);
        r.onsuccess = () => resolve(r.result);
        r.onerror = () => reject(r.error);
    });
    try {
        const tx = db.transaction('values','readwrite',{durability:'strict'});
        const r = tx.objectStore('values').put(new Blob([new Uint8Array(8*1024*1024)]),'overflow');
        return await new Promise(resolve => {
            tx.oncomplete = () => resolve('committed');
            tx.onabort = () => resolve(r.error?.name || tx.error?.name || 'unconfirmed');
        });
    } finally { db.close(); }
})()"#;

fn only_profile(root: &Path) -> PathBuf {
    let profiles = mounted(root).join("profiles");
    let mut entries = fs::read_dir(&profiles).unwrap();
    let profile = entries.next().unwrap().unwrap();
    assert!(profile.file_type().unwrap().is_dir());
    assert!(entries.next().is_none());
    profile.path()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires macOS, managed Chromium and a disposable 512 MiB APFS image"]
async fn chromium_recovers_after_apfs_quota_exhaustion() {
    for name in [
        "BAMBOO_BROWSER_HOST_SCRIPT",
        "BAMBOO_BROWSER_NODE",
        "BAMBOO_BROWSER_EXECUTABLE",
    ] {
        assert!(std::env::var_os(name).is_none(), "unset {name} first");
    }
    // Never let TempDir recursively remove a mount on panic. A failed run
    // retains the dedicated fixture for inspection, including its writer fences.
    let root = tempfile::Builder::new()
        .prefix("bamboo-apfs-")
        .tempdir()
        .unwrap()
        .keep()
        .canonicalize()
        .unwrap();
    eprintln!("Disposable APFS account {}", root.display());
    let url = site().await;
    let profiles = root.join("browser-profiles");
    let browser = BrowserManager::with_profile_root(profiles.clone());
    let first = open(&browser, &url, CHAT).await;
    assert_eq!(evaluate(&browser, &first, SEED).await, true);
    browser.close(CHAT).await.unwrap();
    browser.shutdown().await;
    let receipt = inspect(&root);
    let profile = only_profile(&root);
    let checkpoint = profile.join(".bamboo-session-cookies-v1.json");
    let original = fs::read(&checkpoint).unwrap();
    let expected = json!(["session=original", "original", "original"]);

    let writer = BrowserManager::with_profile_root(profiles.clone());
    let page = open(&writer, &url, CHAT).await;
    assert_eq!(evaluate(&writer, &page, PROBE).await, expected);
    let filler = fill(&root, &receipt);
    let failure = evaluate(&writer, &page, WRITE_BLOB).await;
    eprintln!("Chromium IndexedDB write outcome {failure}");
    assert!(matches!(
        failure.as_str(),
        Some("DataError" | "UnknownError" | "AbortError" | "QuotaExceededError" | "unconfirmed")
    ));
    assert_eq!(fs::read(&checkpoint).unwrap(), original);
    assert!(matches!(BrowserManager::with_profile_root(profiles.clone())
        .open("other").await,
        Err(BrowserError::Unavailable(reason)) if reason == "browser profile directory unavailable"));
    filler.close().unwrap();
    // Force a new checkpoint through the current owner after reclaiming space.
    assert_eq!(
        evaluate(
            &writer,
            &page,
            "(() => { document.cookie = 'retry=ok; Path=/'; return true; })()"
        )
        .await,
        true
    );
    let recovered = fs::read(&checkpoint).unwrap();
    assert_ne!(recovered, original);
    writer.close(CHAT).await.unwrap();
    writer.shutdown().await;

    let state = web::Data::new(
        AppState::new_with_memory_store(root.clone(), MemoryStore::new(root.join("jiandu")))
            .await
            .unwrap(),
    );
    let restored = open(&state.browser, &url, CHAT).await;
    assert_eq!(
        evaluate(&state.browser, &restored, PROBE).await,
        json!(["retry=ok; session=original", "original", "original"])
    );
    assert_eq!(inspect(&root), receipt);
    state.browser.close(CHAT).await.unwrap();

    // Emulate an earlier owner whose close was never acknowledged. Only the
    // marker we created on an already closed account is removed by this test.
    let marker = profiles
        .join(profile.file_name().unwrap())
        .join(".bamboo-profile-writer-exit-unconfirmed");
    let mut fence = File::create_new(&marker).unwrap();
    fence.write_all(b"synthetic unconfirmed writer").unwrap();
    fence.sync_all().unwrap();
    assert!(matches!(state.browser.open("blocked").await,
        Err(BrowserError::Unavailable(reason)) if reason == "browser writer exit unconfirmed"));
    assert!(dev::reset(state.clone()).await.is_err());
    assert_eq!(fs::read(&checkpoint).unwrap(), recovered);
    assert_eq!(fs::read(&marker).unwrap(), b"synthetic unconfirmed writer");
    assert_eq!(
        fs::symlink_metadata(&marker).unwrap().ino(),
        fence.metadata().unwrap().ino()
    );
    fs::remove_file(&marker).unwrap();
    drop(fence);

    assert!(dev::reset(state.clone())
        .await
        .unwrap()
        .status()
        .is_success());
    assert!(!checkpoint.try_exists().unwrap());
    assert!(matches!(
        state.browser.open(CHAT).await,
        Err(BrowserError::NotOpen)
    ));
    let cleared = open(&state.browser, &url, "after-reset").await;
    assert_eq!(
        evaluate(&state.browser, &cleared, PROBE).await,
        json!(["", null, null])
    );
    state.browser.close(cleared.chat).await.unwrap();
    state.shutdown().await;
    drop(state);
    assert_eq!(inspect(&root), receipt);
    assert!(Command::new("/usr/bin/hdiutil")
        .arg("detach")
        .arg(mounted(&root))
        .status()
        .unwrap()
        .success());
    let mount = mounted(&root);
    if mount.try_exists().unwrap() {
        assert_eq!(
            mount.metadata().unwrap().dev(),
            root.metadata().unwrap().dev()
        );
        fs::remove_dir(mount).unwrap();
    }
    fs::remove_dir_all(root).unwrap();
}
