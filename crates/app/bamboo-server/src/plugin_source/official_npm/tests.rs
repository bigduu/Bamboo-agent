use super::super::tests::build_targz;
use super::*;
use bamboo_config::{PublisherMode, TrustedKey};
use ed25519_dalek::{Signer, SigningKey};

#[test]
fn official_specs_never_allow_an_unreviewed_version_or_generic_npm_fallback() {
    for (package, release) in [
        (NOVA, None),
        (LEGACY_NOVA_PACKAGE, None),
        (JIANDU, jiandu_release()),
    ] {
        assert!(is_official(package));
        assert!(resolve(package, "latest").is_err());
        assert!(resolve(package, "../escape").is_err());
        if let Some(release) = release {
            let approved = resolve(package, &release.version).unwrap();
            routes::archive(&approved).unwrap();
            assert!(PluginTrustConfig::default().is_host_trusted(
                &PluginTrustConfig::official_npm_url(approved.id, &approved.version)
            ));
            assert_eq!(
                PluginTrustConfig::official_npm_url(approved.id, &approved.version),
                format!(
                    "https://registry.npmjs.org/{package}/-/{}-plugin-{}.tgz",
                    release.id, release.version
                )
            );
        }
    }
    assert!(!is_official("@other/nova-plugin"));
    assert!(!PluginTrustConfig::default()
        .is_host_trusted("https://registry.npmjs.org/@bigduu/nova-plugin-other/-/bad.tgz"));
}

#[tokio::test]
async fn old_lotus_requests_cannot_install_historical_nova_or_fall_through_to_npm() {
    for package in [LEGACY_NOVA_PACKAGE, NOVA] {
        assert_eq!(canonical_request(package), NOVA);
        assert!(is_official(package));
        for version in ["0.3.3", "0.3.7", "0.3.8-rc.1", "latest"] {
            assert!(exact(package, version, &PluginTrustConfig::default())
                .await
                .is_err());
        }
    }
    assert_eq!(Discovery::Nova.minimum(), "0.3.8");
}

#[test]
fn nova_linux_uses_the_signed_architecture_without_cross_arch_fallback() {
    let os = "linux";
    let mut entries: Vec<(&str, &[u8])> = vec![
        (
            "package/package.json",
            br#"{"name":"@bigduu/nova","version":"0.3.8"}"#,
        ),
        ("package/bundle.tar.gz", b"bundle"),
        ("package/bundle.tar.gz.sig", b"signature"),
        ("package/bin/linux/nova", b"x64"),
        ("package/bin/linux-arm64/nova", b"arm64"),
    ];
    let archive = build_targz(&entries);
    for (arch, expected) in [("x86_64", "x64"), ("aarch64", "arm64")] {
        let platform = binary_platform("nova", os, arch).unwrap();
        let mirror = read_mirror(
            &archive,
            &format!("package/bin/{platform}/nova"),
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(mirror.binary, expected.as_bytes());
    }
    entries.pop();
    let missing = build_targz(&entries);
    assert!(read_mirror(&missing, "package/bin/linux-arm64/nova", 1024 * 1024).is_err());
    assert_eq!(binary_platform("nova", os, "arm"), None);
    assert_eq!(binary_platform("jiandu", os, "aarch64"), Some("linux"));
    assert_eq!(binary_platform("nova", "macos", "aarch64"), Some("macos"));
}

fn fixture(fault: &str) -> (OfficialRelease, PluginTrustConfig, Vec<u8>) {
    fixture_for("jiandu", fault)
}

fn fixture_for(id: &'static str, fault: &str) -> (OfficialRelease, PluginTrustConfig, Vec<u8>) {
    let os = std::env::consts::OS;
    let manifest = serde_json::json!({
        "id":id, "name":"Test", "version":"1.0.0", "platforms":[os],
        "provides": {}, "artifacts":{(os):{
            "url":"https://example.invalid/must-not-download.tar.gz", "sha256":"0".repeat(64)
        }}
    })
    .to_string();
    let bundle = build_targz(&[
        ("plugin.json", manifest.as_bytes()),
        ("README.md", b"signed"),
    ]);
    let key = SigningKey::from_bytes(&[93; 32]);
    let policy = PluginTrustConfig {
        publisher_mode: PublisherMode::Explicit,
        trusted_keys: vec![TrustedKey {
            label: "fixture".into(),
            algorithm: "ed25519".into(),
            public_key: hex::encode(key.verifying_key().to_bytes()),
        }],
        ..Default::default()
    };
    let binary = b"fixture executable";
    let release = OfficialRelease {
        distribution: None,
        id,
        version: "1.0.0".into(),
        sha256: sha256_hex(&bundle),
        executable_sha256: sha256_hex(binary),
        manifest_sha256: sha256_hex(manifest.as_bytes()),
    };
    let mut signature = key.sign(&bundle).to_bytes();
    if fault == "signature" {
        signature[0] ^= 1;
    }
    let signature = hex::encode(signature);
    let platform = binary_platform(id, os, std::env::consts::ARCH).unwrap();
    let path = format!(
        "package/bin/{platform}/{id}{}",
        std::env::consts::EXE_SUFFIX
    );
    let name = match (id, fault) {
        ("nova", "legacy") => "@bigduu/nova-plugin",
        ("nova", _) => "@bigduu/nova",
        _ => "@bigduu/jiandu-plugin",
    };
    let package = serde_json::json!({"name":name,"version":"1.0.0"}).to_string();
    let mut entries: Vec<(&str, &[u8])> = vec![
        ("package/package.json", package.as_bytes()),
        (
            "package/bin/nova.js",
            b"throw new Error('never run the launcher')",
        ),
        ("package/bundle.tar.gz", &bundle),
        ("package/bundle.tar.gz.sig", signature.as_bytes()),
        ("package/plugin.json", b"untrusted manifest"),
        ("package/README.md", b"untrusted readme"),
        ("package/hooks/hooks.json", b"untrusted hooks"),
        (&path, if fault == "binary" { b"wrong" } else { binary }),
    ];
    if fault == "duplicate" {
        entries.push((&path, binary));
    }
    (release, policy, build_targz(&entries))
}

#[tokio::test]
async fn unified_nova_stages_only_the_signed_payload_and_records_its_new_source() {
    for fault in ["", "legacy"] {
        let (release, policy, bytes) = fixture_for("nova", fault);
        let expected = release.sha256.clone();
        let dir = tempfile::tempdir().unwrap();
        let result = stage(release, &policy, bytes, "npm", dir.path(), 1024 * 1024).await;
        if fault == "legacy" {
            assert!(result.is_err());
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
            continue;
        }
        let (_, source) = result.unwrap();
        assert_eq!(
            source.official_digest("nova", "1.0.0", ""),
            Some(expected.as_str())
        );
        assert!(
            matches!(source, PluginSource::Npm { package, bundle:Some(_), .. } if package == "@bigduu/nova")
        );
        assert!(!dir.path().join("bin/nova.js").exists());
        assert!(!dir.path().join("hooks").exists());
    }
}

#[tokio::test]
async fn stages_only_signed_files_and_pinned_binary_with_npm_provenance() {
    let (release, policy, bytes) = fixture("");
    let expected = release.sha256.clone();
    let dir = tempfile::tempdir().unwrap();
    let (manifest, provenance) = stage(release, &policy, bytes, "npm", dir.path(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(manifest.id, "jiandu");
    assert_eq!(
        provenance.official_digest("jiandu", "1.0.0", ""),
        Some(expected.as_str())
    );
    assert!(provenance.official_digest("nova", "1.0.0", "").is_none());
    assert!(provenance.official_digest("jiandu", "1.0.1", "").is_none());
    assert!(matches!(provenance, PluginSource::Npm {
        package, version, bundle: Some(receipt)
    } if package == JIANDU && version == "1.0.0" && receipt.signed_by == "fixture"));
    assert!(!dir.path().join("hooks").exists());
    assert_eq!(
        std::fs::read(dir.path().join("README.md")).unwrap(),
        b"signed"
    );
    let binary = dir
        .path()
        .join("bin")
        .join(std::env::consts::OS)
        .join(format!("jiandu{}", std::env::consts::EXE_SUFFIX));
    assert_eq!(std::fs::read(binary).unwrap(), b"fixture executable");
}

#[tokio::test]
async fn rejects_unsigned_or_ambiguous_mirrors_before_unpacking() {
    for fault in ["binary", "signature", "duplicate"] {
        let (release, policy, bytes) = fixture(fault);
        let dir = tempfile::tempdir().unwrap();
        assert!(
            stage(release, &policy, bytes, "npm", dir.path(), 1024 * 1024)
                .await
                .is_err()
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

/// Release smoke using the actual output of scripts/plugin-npm.py. Run on an
/// isolated host without BAMBOO_TEST_JIANDU_PLUGIN to cover production trust.
#[actix_web::test]
#[ignore = "requires a signed Jiandu npm package in BAMBOO_JIANDU_TGZ"]
async fn signed_jiandu_package_connects_and_rechecks_trust_before_reusing_pipe() {
    use super::super::{capture_bundle_directory, PreparedPlugin, MAX_DECOMPRESSED_BYTES};
    use crate::{app_state::AppState, plugin_installer::ServerPluginInstaller};
    use bamboo_plugin::InstallDisposition;

    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    let root = tempfile::tempdir().unwrap();
    let mut state = AppState::new(root.path().join("home")).await.unwrap();
    state.wait_for_boot_reconcile_services().await;
    state.stop_config_watcher_for_test();
    let state = actix_web::web::Data::new(state);
    let memory = &state.memory_store;
    assert_eq!(
        memory
            .read_session_topic("abc", "default")
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotFound
    );
    let registration = memory.wait_for_plugin_registration();
    tokio::pin!(registration);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut registration)
            .await
            .is_err()
    );
    let plugins = state.app_data_dir.join("plugins");
    let prepared_dir = plugins.join(".staging-smoke");
    tokio::fs::create_dir_all(&prepared_dir).await.unwrap();
    let bytes = tokio::fs::read(std::env::var_os("BAMBOO_JIANDU_TGZ").unwrap())
        .await
        .unwrap();
    let release = jiandu_release().unwrap();
    let policy = release
        .strict_policy(&state.config.read().await.plugin_trust)
        .unwrap();
    let (manifest, source) = stage(
        release,
        &policy,
        bytes,
        "npm",
        &prepared_dir,
        MAX_DECOMPRESSED_BYTES,
    )
    .await
    .unwrap();
    let (handle, candidate_identity) = capture_bundle_directory(&prepared_dir).unwrap();
    let candidate = PreparedPlugin {
        manifest,
        source,
        prepared_dir,
        candidate_identity,
        plugin_dir: plugins.join("jiandu"),
        _candidate_handle: handle,
    };
    let installer = ServerPluginInstaller::new(state.clone());
    candidate
        .install_official(
            &installer,
            InstallDisposition::FailIfInstalled,
            "jiandu",
            installer.begin_mutation().await.unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), registration)
        .await
        .expect("maintenance can start after activation");
    memory
        .write_session_topic("abc", "default", "plugin round trip")
        .await
        .unwrap();
    // A migrated desktop must keep its existing pipe across unrelated edits.
    {
        let mut config = state.config.write().await;
        config.plugin_trust.trusted_hosts = vec!["github.com/bigduu/".into()];
        assert!(config.plugin_trust.revoke_official_publisher("magpie"));
    }
    assert_eq!(
        memory
            .read_session_topic("abc", "default")
            .await
            .unwrap()
            .unwrap()
            .trim(),
        "plugin round trip"
    );
    state
        .config
        .write()
        .await
        .plugin_trust
        .revoke_official_publisher("jiandu");
    assert_eq!(
        memory
            .read_session_topic("abc", "default")
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::PermissionDenied
    );
    state.shutdown().await;
}

/// Exercise the old URL receipt and the current managed npm destination
/// with immutable, signed pre-migration bundles. Never touch the live home.
#[actix_web::test]
#[ignore = "requires BAMBOO_LEGACY_PLUGIN_FIXTURES and access to the npm registry"]
async fn live_legacy_url_to_discovered_npm_upgrade() {
    use super::super::{capture_bundle_directory, PreparedPlugin, MAX_DECOMPRESSED_BYTES};
    use crate::{app_state::AppState, plugin_installer::ServerPluginInstaller};
    use bamboo_plugin::{InstallDisposition, PluginInstaller};
    let fixtures =
        std::path::PathBuf::from(std::env::var_os("BAMBOO_LEGACY_PLUGIN_FIXTURES").unwrap());
    let root = tempfile::tempdir().unwrap();
    let mut state = AppState::new(root.path().join("home")).await.unwrap();
    state.wait_for_boot_reconcile_services().await;
    state.stop_config_watcher_for_test();
    let state = actix_web::web::Data::new(state);
    let installer = ServerPluginInstaller::new(state.clone());
    let plugins = state.app_data_dir.join("plugins");
    let trust = state.config.read().await.plugin_trust.clone();
    let nova: serde_json::Value = serde_json::from_str(include_str!(
        "../../handlers/agent/plugin/official-nova.json"
    ))
    .unwrap();
    let jiandu: serde_json::Value =
        serde_json::from_str(bamboo_memory::memory_store::OFFICIAL_JIANDU_JSON).unwrap();
    for (base, old, rows, field) in [
        (
            nova_release(),
            "0.3.1",
            &nova["connectors"],
            "bundle_sha256",
        ),
        (
            jiandu_release(),
            "0.9.0",
            &jiandu["legacy_releases"],
            "sha256",
        ),
    ] {
        let Some(base) = base else { continue };
        let id = base.id;
        let row = rows
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["version"] == old)
            .unwrap();
        let legacy = OfficialRelease {
            id,
            version: old.into(),
            distribution: None,
            sha256: row[field].as_str().unwrap().into(),
            manifest_sha256: row["manifest_sha256"].as_str().unwrap().into(),
            executable_sha256: row["executable_sha256"][std::env::consts::OS]
                .as_str()
                .unwrap()
                .into(),
        };
        let policy = legacy.strict_policy(&trust).unwrap();
        let prepared_dir = plugins.join(".staging-legacy");
        tokio::fs::create_dir_all(&prepared_dir).await.unwrap();
        let bytes = tokio::fs::read(fixtures.join(format!("old-{id}.tgz")))
            .await
            .unwrap();
        let (manifest, _) = stage(
            legacy.clone(),
            &policy,
            bytes,
            "npm",
            &prepared_dir,
            MAX_DECOMPRESSED_BYTES,
        )
        .await
        .unwrap();
        let (handle, candidate_identity) = capture_bundle_directory(&prepared_dir).unwrap();
        let source = PluginSource::Url {
            url: row["bundle_url"]
                .as_str()
                .or_else(|| row["manifest_url"].as_str())
                .unwrap()
                .into(),
            sha256: Some(legacy.sha256),
            signed_by: Some(format!("{id} (bigduu official)")),
            allow_unverified: false,
            allow_unsigned: false,
            allow_untrusted_host: false,
            insecure: false,
        };
        let candidate = PreparedPlugin {
            manifest,
            source,
            prepared_dir,
            candidate_identity,
            plugin_dir: plugins.join(id),
            _candidate_handle: handle,
        };
        let installed = candidate
            .install_official(
                &installer,
                InstallDisposition::FailIfInstalled,
                id,
                installer.begin_mutation().await.unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(installed.version, old);
        let target = latest(base, &trust).await.unwrap();
        let upgraded = super::super::install_server_plugin_from_source(
            &installer,
            target.input(),
            &plugins,
            &trust,
            InstallDisposition::Upgrade,
            Some(id),
        )
        .await
        .unwrap();
        assert_eq!(target.version, upgraded.version);
        assert!(matches!(
            upgraded.source,
            PluginSource::Npm {
                bundle: Some(_),
                ..
            }
        ));
        eprintln!("{id}: {old} -> {}", target.version);
        installer.uninstall(id).await.unwrap();
        assert!(!upgraded.plugin_dir.exists());
    }
    state.shutdown().await;
}
