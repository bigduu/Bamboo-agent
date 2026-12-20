use super::*;
use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};

type Env = HashMap<&'static str, OsString>;

#[tokio::test]
async fn native_shutdown_requires_every_cleanup_to_confirm_writer_exit() {
    use super::super::{BrowserCleanup, BrowserManager};
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("browser-profiles");
    let manager = BrowserManager::with_profile_root(root.clone());
    assert!(manager.verify_native_writers().is_err());
    let owner = BrowserCleanup::register(&manager.lifecycle);
    let mut shutdown = Box::pin(manager.shutdown());
    assert!(futures::poll!(shutdown.as_mut()).is_pending());
    assert!(manager.verify_native_writers().is_err());
    owner.finish();
    shutdown.await;
    manager.verify_native_writers().unwrap();
    assert!(!root.exists());

    let manager = BrowserManager::with_profile_root(root.clone());
    let failed = BrowserCleanup::register(&manager.lifecycle);
    failed.quarantine(None, None);
    manager.shutdown().await;
    assert!(*failed.done.borrow());
    assert!(manager.verify_native_writers().is_err());
    // A legacy CLI continues to report its existing shutdown result.
    manager.ensure_native_shutdown().unwrap();
    assert!(!root.exists());
}

fn setup() -> (tempfile::TempDir, PathBuf, Env) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let exe = root.join("bamboo");
    let host = root.join("browser-host");
    let extensions = root.join("BrowserExtensions");
    fs::write(&exe, b"fixture").unwrap();
    // Only inspect the fixture file. macOS platform binaries must run from
    // their original, signed location, not a copy in a temporary directory.
    fs::copy("/usr/bin/env", &host).unwrap();
    fs::create_dir(&extensions).unwrap();
    fs::set_permissions(&extensions, fs::Permissions::from_mode(0o700)).unwrap();
    let env = HashMap::from([
        (HOST, host.into_os_string()),
        (TOKEN, "0123456789abcdef".repeat(4).into()),
        (
            SOCKET,
            format!("/tmp/bamboo-native-{}.sock", uuid::Uuid::new_v4()).into(),
        ),
        (EXTENSIONS, extensions.into_os_string()),
        (CHROMIUM, "/usr/bin/true".into()),
    ]);
    (tmp, exe, env)
}

fn read(exe: &Path, env: &mut Env) -> Result<Option<NativeHost>, &'static str> {
    read_configuration(|name| env.remove(name), || Ok(exe.to_owned()))
}

#[test]
fn legacy_chromium_option_alone_does_not_select_a_native_host() {
    let mut env = HashMap::from([(CHROMIUM, "legacy".into())]);
    assert!(read(Path::new("missing"), &mut env).unwrap().is_none());
    assert_eq!(env[CHROMIUM], "legacy");
}

#[test]
fn native_host_gets_only_its_private_transport_and_never_a_script_argument() {
    let (_tmp, exe, mut env) = setup();
    let original = env.clone();
    for name in [
        "BAMBOO_BROWSER_NODE",
        "BAMBOO_BROWSER_HOST_SCRIPT",
        "PLAYWRIGHT_BROWSERS_PATH",
        "SECRET_API_KEY",
    ] {
        env.insert(name, "not-inherited".into());
    }
    let config = read(&exe, &mut env).unwrap().unwrap();
    for name in original.keys() {
        assert!(!env.contains_key(name));
    }
    config.verify().unwrap();
    let command = config.command().into_std();
    assert_eq!(command.get_program(), original[HOST]);
    assert_eq!(command.get_args().count(), 0);
    let mut probe = Command::new("/usr/bin/env");
    probe.env("SECRET_API_KEY", "not-inherited");
    config.configure(&mut probe);
    let output = probe.into_std().output().unwrap();
    assert!(output.status.success());
    let lines = String::from_utf8(output.stdout).unwrap();
    let vars: HashMap<_, _> = lines
        .lines()
        .filter_map(|line| line.split_once('='))
        .collect();
    assert_eq!(vars["BAMBOO_BROWSER_HOST_PROTOCOL"], "2");
    assert_eq!(vars["PATH"], "/usr/bin:/bin:/usr/sbin:/sbin");
    for name in [TOKEN, SOCKET, EXTENSIONS, CHROMIUM] {
        assert_eq!(vars[name], original[name].to_str().unwrap());
    }
    assert!(!vars.contains_key(HOST));
    assert!(env.keys().all(|name| !vars.contains_key(name)));
}

#[test]
fn incomplete_or_malformed_native_capabilities_are_consumed_and_rejected() {
    let (_tmp, exe, original) = setup();
    for missing in [TOKEN, SOCKET, HOST, EXTENSIONS, CHROMIUM] {
        let mut env = original.clone();
        env.remove(missing);
        assert!(read(&exe, &mut env).is_err());
        assert!(env.is_empty());
    }
    for (name, value) in [
        (TOKEN, "A".repeat(64)),
        (TOKEN, "a".repeat(63)),
        (TOKEN, "f".repeat(65)),
        (TOKEN, "g".repeat(64)),
        (SOCKET, "../peer".to_owned()),
        (SOCKET, "/tmp/../peer".to_owned()),
        (SOCKET, exe.to_str().unwrap().to_owned()),
        (HOST, "browser-host".into()),
        (HOST, "/usr/bin/true".into()),
        (EXTENSIONS, "BrowserExtensions".into()),
        (CHROMIUM, "chromium".into()),
        (CHROMIUM, "/etc/hosts".into()),
    ] {
        let mut env = original.clone();
        env.insert(name, value.into());
        assert!(read(&exe, &mut env).is_err());
        assert!(env.is_empty());
    }
}

#[test]
fn refuse_links_non_programs_and_replacements_after_admission() {
    let (_tmp, exe, env) = setup();
    let original = read(&exe, &mut env.clone()).unwrap().unwrap();
    let host = Path::new(&env[HOST]);
    let saved = host.with_extension("original");
    fs::rename(host, &saved).unwrap();
    fs::copy(&saved, host).unwrap();
    assert!(original.verify().is_err());
    fs::remove_file(host).unwrap();
    symlink(&saved, host).unwrap();
    assert!(read(&exe, &mut env.clone()).is_err());
    fs::remove_file(host).unwrap();
    fs::hard_link(&saved, host).unwrap();
    assert!(read(&exe, &mut env.clone()).is_err());
    fs::remove_file(host).unwrap();
    fs::create_dir(host).unwrap();
    assert!(read(&exe, &mut env.clone()).is_err());
    fs::remove_dir(host).unwrap();
    fs::write(host, b"#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(host, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(read(&exe, &mut env.clone()).is_err());
    fs::remove_file(host).unwrap();
    fs::rename(saved, host).unwrap();
    for mode in [0o600, 0o777, 0o4755] {
        fs::set_permissions(host, fs::Permissions::from_mode(mode)).unwrap();
        assert!(read(&exe, &mut env.clone()).is_err());
    }
}

#[test]
fn an_extensions_or_socket_substitution_prevents_spawn() {
    let (_tmp, exe, mut env) = setup();
    let socket = PathBuf::from(&env[SOCKET]);
    let extensions = PathBuf::from(&env[EXTENSIONS]);
    let native = read(&exe, &mut env).unwrap().unwrap();
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    assert!(native.verify().is_ok());
    drop(listener);
    fs::remove_file(&socket).unwrap();
    symlink(&exe, &socket).unwrap();
    let invalid = native.verify();
    fs::remove_file(&socket).unwrap();
    assert!(invalid.is_err());
    fs::remove_dir(&extensions).unwrap();
    fs::create_dir(&extensions).unwrap();
    assert!(native.verify().is_err());
}
