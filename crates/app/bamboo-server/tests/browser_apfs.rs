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
                if let Ok(n) = stream.read(&mut request).await {
                    let (kind, body) = if request[..n].starts_with(b"GET /download ") {
                        ("application/octet-stream", "test")
                    } else {
                        (
                            "text/html",
                            r#"<!doctype html><title>Account test</title>
                        <p id="state"></p><input id="text">
                        <button id="apply">Apply</button><a id="download" href="/download" download>Download</a>
                        <script>
                        const statusText = document.querySelector('#state');
                        statusText.textContent = document.cookie || localStorage.getItem('keep') ? 'Has login' : 'No login';
                        document.querySelector('#apply').onclick = () => {
                            statusText.textContent = 'Applied ' + document.querySelector('#text').value;
                            localStorage.setItem('keep','isolated');
                            document.cookie='session=isolated; Path=/';
                        };
                        </script>"#,
                        )
                    };
                    let reply = format!("HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                    let _ = stream.write_all(reply.as_bytes()).await;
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

fn account() -> PathBuf {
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
    root
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires macOS, managed Chromium and a disposable 512 MiB APFS image"]
async fn chromium_recovers_after_apfs_quota_exhaustion() {
    let root = account();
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
    detach(&root, &receipt);
    fs::remove_dir_all(root).unwrap();
}

fn detach(root: &Path, receipt: &Value) {
    assert_eq!(inspect(root), *receipt);
    assert!(Command::new("/usr/bin/hdiutil")
        .arg("detach")
        .arg(mounted(root))
        .status()
        .unwrap()
        .success());
    let mount = mounted(root);
    if mount.try_exists().unwrap() {
        assert_eq!(
            mount.metadata().unwrap().dev(),
            root.metadata().unwrap().dev()
        );
        fs::remove_dir(mount).unwrap();
    }
}

/// The workbench and the isolated tool share a deletion fence only. Both
/// processes exercise the real Host on distinct, OS-verified volumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires managed Chromium and two disposable APFS images"]
async fn isolated_tool_cannot_change_workbench_state() {
    use bamboo_agent_core::tools::{Tool, ToolCtx, ToolOutcome, ToolResult};
    use bamboo_server::tools::BrowserTool;
    use std::sync::Arc;

    async fn call(tool: &BrowserTool, mut args: Value) -> ToolResult {
        let mut ctx = ToolCtx::none("isolated-browser");
        ctx.session_id = Some(Arc::from(CHAT));
        args["instance"] = json!("isolated");
        let ToolOutcome::Completed(result) = tool.invoke(args, ctx).await.unwrap() else {
            panic!("browser call did not finish")
        };
        assert!(result.success);
        result
    }

    let root = account();
    let url = site().await;
    let isolated = root.join("browser-isolated-v1");
    let browser = Arc::new(BrowserManager::with_profile_root(
        root.join("browser-profiles"),
    ));
    let tool = BrowserTool::new(browser.clone());
    let workbench = open(&browser, &url, CHAT).await;
    assert_eq!(evaluate(&browser, &workbench, SEED).await, true);
    let before = browser.state(CHAT).await.unwrap();
    let main = inspect(&root);
    let nav = call(&tool, json!({"action":"navigate","url":url})).await;
    let tab: Value = serde_json::from_str(&nav.result).unwrap();
    let epoch = &tab["page_epoch"];
    assert_ne!(epoch, &before["page_epoch"]);
    assert_ne!(tab["active_tab_id"], before["active_tab_id"]);
    assert_eq!(tab["profile_mode"], "clean");
    let scratch = inspect(&isolated);
    assert_ne!(main["volumeUuid"], scratch["volumeUuid"]);
    assert_ne!(main["mountDevice"], scratch["mountDevice"]);
    let snapshot = call(&tool, json!({"action":"snapshot"})).await;
    assert!(
        snapshot.result.contains("No login"),
        "unexpected account state"
    );
    call(
        &tool,
        json!({"action":"fill","selector":"#text","text":"priv","expected_epoch":epoch}),
    )
    .await;
    call(
        &tool,
        json!({"action":"type","text":"ate","expected_epoch":epoch}),
    )
    .await;
    call(
        &tool,
        json!({"action":"click","selector":"#apply","expected_epoch":epoch}),
    )
    .await;
    assert!(call(&tool, json!({"action":"snapshot"}))
        .await
        .result
        .contains("Applied private"));
    call(
        &tool,
        json!({"action":"scroll","delta_y":50,"expected_epoch":epoch}),
    )
    .await;
    let screenshot = call(&tool, json!({"action":"screenshot"})).await;
    assert_eq!(screenshot.images.len(), 1);
    let download = call(
        &tool,
        json!({"action":"download","selector":"#download","expected_epoch":epoch}),
    )
    .await;
    let downloaded: Value = serde_json::from_str(&download.result).unwrap();
    assert_eq!(downloaded["byte_count"], 4);
    let after = browser.state(CHAT).await.unwrap();
    for field in ["page_epoch", "active_tab_id", "tabs"] {
        assert_eq!(before[field], after[field]);
    }
    assert_eq!(
        evaluate(&browser, &workbench, PROBE).await,
        json!(["session=original", "original", "original"])
    );
    call(
        &tool,
        json!({"action":"close_isolated","expected_epoch":epoch}),
    )
    .await;
    assert_eq!(
        fs::read_dir(mounted(&isolated).join("tmp"))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(fs::read_dir(only_profile(&isolated)).unwrap().count(), 0);
    assert_eq!(
        browser.state(CHAT).await.unwrap()["page_epoch"],
        before["page_epoch"]
    );
    call(&tool, json!({"action":"navigate","url":url})).await;
    let mut ctx = ToolCtx::none("previous-instance");
    ctx.session_id = Some(Arc::from(CHAT));
    assert!(tool
        .invoke(
            json!({"action":"close_isolated","instance":"isolated","expected_epoch":epoch}),
            ctx
        )
        .await
        .is_err());
    let reopened = call(&tool, json!({"action":"tabs"})).await;
    let tabs: Value = serde_json::from_str(&reopened.result).unwrap();
    assert_ne!(tabs["page_epoch"], *epoch);
    assert_eq!(tabs["tabs"].as_array().unwrap().len(), 1);
    assert!(call(&tool, json!({"action":"snapshot"}))
        .await
        .result
        .contains("No login"));
    browser.retire(CHAT).await.unwrap();
    assert_eq!(
        fs::read_dir(mounted(&isolated).join("tmp"))
            .unwrap()
            .count(),
        0
    );
    let mut ctx = ToolCtx::none("deleted-chat");
    ctx.session_id = Some(Arc::from(CHAT));
    assert!(tool
        .invoke(json!({"instance":"isolated","action":"tabs"}), ctx)
        .await
        .is_err());
    browser.shutdown().await;
    detach(&isolated, &scratch);
    detach(&root, &main);
    fs::remove_dir_all(root).unwrap();
}
