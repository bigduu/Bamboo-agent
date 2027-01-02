use super::*;
use crate::test_http::TestApp as _;
use actix_web::{test as http_test, App};
use bamboo_infrastructure::test_support::within_secs;
use bamboo_plugin::{Platform, RegisteredCapabilities};
use chrono::Utc;
use sha2::{Digest, Sha256};
use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn mac() -> Host {
    Host::for_platform("macos", "aarch64")
}

fn missing() -> &'static str {
    r#"{"success":true,"state":"missing","message":"No app","next_action":"Install explicitly"}"#
}

fn artifact() -> AppArtifact {
    AppArtifact {
        artifact_id: "nova-0.3.1-macos-development".into(),
        version: "0.3.1".into(),
        url: "https://github.com/bigduu/Nova/releases/download/v0.3.1/nova-v0.3.1-universal-apple-darwin-development-app.zip".into(),
        sha256: digest(b"fixture archive"),
        signing: "ad_hoc".into(),
        install_mode: "local_ad_hoc".into(),
        development: true,
    }
}

async fn state(dir: &Path) -> web::Data<AppState> {
    let mut state = AppState::new_with_memory_store(
        dir.join("bamboo"),
        bamboo_memory::memory_store::MemoryStore::new(dir.join("isolated-memory")),
    )
    .await
    .unwrap();
    // These transport/provenance fixtures deliberately own in-memory config;
    // unrelated live reload must not replace it or start fake MCP commands.
    state.stop_config_watcher_for_test();
    web::Data::new(state)
}

async fn save(state: &AppState, entry: InstalledPlugin) {
    InstalledPlugins {
        removed_official: Default::default(),
        plugins: vec![entry],
    }
    .save(&state.app_data_dir.join("plugins/installed.json"))
    .await
    .unwrap();
}

#[cfg(unix)]
async fn script(path: &Path, body: &str) -> Vec<u8> {
    use std::os::unix::fs::PermissionsExt;
    let bytes = format!("#!/bin/sh\nset -eu\n{body}\n").into_bytes();
    tokio::fs::write(path, &bytes).await.unwrap();
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
        .await
        .unwrap();
    bytes
}

#[cfg(unix)]
fn quoted(path: &Path) -> String {
    format!("'{}'", path.to_str().unwrap().replace('\'', "'\\''"))
}

#[cfg(unix)]
async fn run_fixture(
    path: &Path,
    args: &[String],
    timeout: Duration,
    legacy: bool,
) -> Result<AppReport, &'static str> {
    let temporary = tempfile::tempdir().unwrap();
    let command = if path.exists() {
        VerifiedCli::snapshot(&tokio::fs::read(path).await.unwrap(), temporary)
            .await
            .unwrap()
    } else {
        VerifiedCli {
            executable: temporary.path().join("missing"),
            _temporary: temporary,
        }
    };
    let private = command._temporary.path().to_path_buf();
    let arguments: Vec<OsString> = args.iter().map(OsString::from).collect();
    let result = run_cli(&command, &arguments, timeout, legacy).await;
    drop(command);
    assert!(!private.exists());
    result
}

#[cfg(unix)]
async fn fixture(
    body: &str,
) -> (
    tempfile::TempDir,
    web::Data<AppState>,
    Catalog,
    InstalledPlugin,
) {
    let dir = tempfile::tempdir().unwrap();
    let state = state(dir.path()).await;
    let plugin_dir = state.app_data_dir.join("plugins/nova");
    tokio::fs::create_dir_all(plugin_dir.join("bin/macos"))
        .await
        .unwrap();
    let manifest = serde_json::to_vec(&serde_json::json!({
        "id":"nova", "name":"Fixture Nova", "version":"0.3.1", "platforms":["macos","windows"],
        "provides":{"prompts":[{"id":"nova_desktop","name":"Nova","content":"Verified previous default"}],"mcp_servers":[
            {"id":"nova", "transport":{"type":"stdio","command":"${platform_bin}","args":["mcp"]}},
            {"id":"nova-chrome-devtools", "enabled":false,
             "transport":{"type":"stdio","command":"${platform_bin}","args":["chrome"]}}
        ]}
    }))
    .unwrap();
    tokio::fs::write(plugin_dir.join("plugin.json"), &manifest)
        .await
        .unwrap();
    let binary = script(&plugin_dir.join("bin/macos/nova"), body).await;
    let release = ConnectorRelease {
        version: "0.3.1".into(),
        bundle_url:
            "https://github.com/bigduu/Nova/releases/download/v0.3.1/nova-plugin-v0.3.1.tar.gz"
                .into(),
        bundle_sha256: "a".repeat(64),
        manifest_sha256: digest(&manifest),
        executable_sha256: BTreeMap::from([("macos".into(), digest(&binary))]),
        legacy_cli: false,
    };
    let entry = InstalledPlugin {
        id: "nova".into(),
        version: release.version.clone(),
        source: PluginSource::Url {
            url: release.bundle_url.clone(),
            sha256: Some(release.bundle_sha256.clone()),
            signed_by: Some("nova (bigduu official)".into()),
            allow_unverified: false,
            allow_unsigned: false,
            allow_untrusted_host: false,
            insecure: false,
        },
        plugin_dir,
        installed_at: Utc::now(),
        status: PluginInstallStatus::Installed,
        registered: RegisteredCapabilities {
            mcp_server_ids: vec!["nova".into(), "nova-chrome-devtools".into()],
            preset_ids: vec!["nova_desktop".into()],
            ..Default::default()
        },
    };
    let parsed: PluginManifest = serde_json::from_slice(&manifest).unwrap();
    state.config.write().await.mcp.servers = parsed
        .provides
        .mcp_servers
        .iter()
        .map(|server| {
            server
                .resolve(&entry.plugin_dir, "nova", Platform::Macos)
                .unwrap()
        })
        .collect();
    save(&state, entry.clone()).await;
    (
        dir,
        state,
        Catalog {
            connectors: vec![release],
            app: Some(artifact()),
        },
        entry,
    )
}

fn receipt(version: &str, bundle: &str, manifest: &str) -> ConnectorRelease {
    ConnectorRelease {
        version: version.into(),
        bundle_url: format!(
            "https://github.com/bigduu/Nova/releases/download/v{version}/nova-plugin-v{version}.tar.gz"
        ),
        bundle_sha256: bundle.into(),
        manifest_sha256: manifest.into(),
        executable_sha256: BTreeMap::from([("macos".into(), digest(b"cli"))]),
        legacy_cli: false,
    }
}

fn installed_with(version: &str, bundle: &str) -> InstalledPlugin {
    InstalledPlugin {
        id: "nova".into(),
        version: version.into(),
        source: PluginSource::Url {
            url: format!(
                "https://github.com/bigduu/Nova/releases/download/v{version}/nova-plugin-v{version}.tar.gz"
            ),
            sha256: Some(bundle.into()),
            signed_by: Some("nova (bigduu official)".into()),
            allow_unverified: false,
            allow_unsigned: false,
            allow_untrusted_host: false,
            insecure: false,
        },
        plugin_dir: PathBuf::from("/var/bamboo/plugins/nova"),
        installed_at: Utc::now(),
        status: PluginInstallStatus::Installed,
        registered: RegisteredCapabilities::default(),
    }
}

/// Nova v0.3.1 was republished under the same version, so the catalog holds two
/// accepted receipts for one version. The installed record's own digest decides
/// which one describes the bytes on disk; version alone must never be used, or
/// accepting the new receipt silently invalidates every existing installation.
#[test]
fn receipt_selection_follows_the_installed_bytes_not_the_version() {
    let newer = receipt("0.3.1", &"1".repeat(64), &"2".repeat(64));
    let older = receipt("0.3.1", &"3".repeat(64), &"4".repeat(64));
    let catalog = Catalog {
        connectors: vec![newer.clone(), older.clone()],
        app: None,
    };

    let old_install = installed_with("0.3.1", &older.bundle_sha256);
    assert_eq!(
        receipt_for(&catalog, &old_install).map(|r| &r.bundle_sha256),
        Some(&older.bundle_sha256),
        "an older installation must select its own accepted receipt"
    );

    let new_install = installed_with("0.3.1", &newer.bundle_sha256);
    assert_eq!(
        receipt_for(&catalog, &new_install).map(|r| &r.bundle_sha256),
        Some(&newer.bundle_sha256),
        "a newer installation must select the receipt it was verified against"
    );

    // Digests are compared case-insensitively, matching the rest of the
    // verification path rather than accepting only one hex spelling.
    let upper = installed_with("0.3.1", &older.bundle_sha256.to_uppercase());
    assert_eq!(
        receipt_for(&catalog, &upper).map(|r| &r.bundle_sha256),
        Some(&older.bundle_sha256)
    );
}

/// An install whose bytes no receipt describes stays unverified: falling back to
/// an arbitrary same-version receipt would claim provenance that was never proven.
#[test]
fn receipt_selection_rejects_unknown_and_ambiguous_installs() {
    let catalog = Catalog {
        connectors: vec![
            receipt("0.3.1", &"1".repeat(64), &"2".repeat(64)),
            receipt("0.3.1", &"3".repeat(64), &"4".repeat(64)),
        ],
        app: None,
    };
    let foreign = installed_with("0.3.1", &"f".repeat(64));
    assert!(
        receipt_for(&catalog, &foreign).is_none(),
        "an unknown digest must not borrow an unrelated receipt"
    );

    // A single receipt may still be returned so the existing validation reports
    // the digest mismatch itself instead of the connector silently vanishing.
    let single = Catalog {
        connectors: vec![receipt("0.3.1", &"1".repeat(64), &"2".repeat(64))],
        app: None,
    };
    assert_eq!(
        receipt_for(&single, &foreign).map(|r| &r.bundle_sha256),
        Some(&"1".repeat(64))
    );

    // Version alone is never enough: a different version selects nothing.
    let other_version = installed_with("0.3.0", &"3".repeat(64));
    assert!(receipt_for(&catalog, &other_version).is_none());

    // Non-URL sources carry no pinned digest and cannot be matched.
    let mut local = installed_with("0.3.1", &"3".repeat(64));
    local.source = PluginSource::LocalDir {
        path: PathBuf::from("/tmp/nova"),
    };
    assert!(receipt_for(&catalog, &local).is_none());
}

#[test]
fn host_matrix_does_not_call_windows_missing_app_a_failure() {
    for (os, arch, supported, reason) in [
        ("macos", "aarch64", true, None),
        ("macos", "x86_64", true, None),
        ("macos", "unknown", false, Some("unsupported_host")),
        ("windows", "x86_64", false, Some("app_not_required")),
        ("windows", "aarch64", false, Some("app_not_required")),
        ("linux", "x86_64", false, Some("app_not_required")),
        ("linux", "aarch64", false, Some("app_not_required")),
        ("linux", "arm", false, Some("unsupported_host")),
    ] {
        let host = Host::for_platform(os, arch);
        assert_eq!((host.supported, host.reason), (supported, reason));
    }
}

#[cfg(unix)]
#[actix_web::test]
async fn migration_accepts_a_verified_legacy_npm_install_but_not_a_relabeled_cli() {
    let (_dir, state, catalog, mut entry) = fixture("exit 1").await;
    for (package, allowed) in [("@bigduu/nova-plugin", true), ("@bigduu/nova", false)] {
        entry.source = PluginSource::Npm {
            package: package.into(),
            version: entry.version.clone(),
            bundle: Some(bamboo_plugin::registry::SignedBundle {
                release: None,
                registry: Some("npm".into()),
                sha256: catalog.connectors[0].bundle_sha256.clone(),
                signed_by: "nova (bigduu official)".into(),
            }),
        };
        assert_eq!(
            legacy_registration_for(&state, &entry, &catalog, "macos", "0.3.8")
                .await
                .is_some(),
            allowed
        );
    }
    state.shutdown().await;
}

#[cfg(unix)]
#[actix_web::test]
async fn legacy_migration_guidance_tracks_registration_without_changing_app_status() {
    let (_dir, state, catalog, entry) = fixture("exit 1").await;
    let path = state.app_data_dir.join("prompt-presets.json");
    let inspect = || async {
        inspect_locked(&state, mac(), &catalog)
            .await
            .unwrap()
            .report
            .connector
    };
    // Missing storage must not turn a failed read into a claim of customization.
    assert_eq!(inspect().await.migration_block, None);
    let original = legacy_registration_for(&state, &entry, &catalog, "macos", "0.3.9")
        .await
        .unwrap();
    let defaults = serde_json::to_vec(&serde_json::json!({"prompts": original.prompts})).unwrap();
    tokio::fs::write(&path, &defaults).await.unwrap();
    let eligible = inspect().await;
    assert_eq!(eligible.state, "verified");
    assert_eq!(eligible.migration_block, None);

    state.config.write().await.mcp.servers[1]
        .denied_tools
        .push("user edit".into());
    let edited = inspect().await;
    assert_eq!(edited.state, "verified");
    assert_eq!(edited.migration_block, Some("nova_mcp_modified"));
    assert_eq!(
        state.config.read().await.mcp.servers[1].denied_tools,
        ["user edit"]
    );
    state.config.write().await.mcp.servers = original.servers;
    tokio::fs::write(&path, br#"{"prompts":[]}"#).await.unwrap();
    assert_eq!(
        inspect().await.migration_block,
        Some("nova_preset_modified")
    );
    tokio::fs::write(&path, defaults).await.unwrap();
    assert_eq!(inspect().await.migration_block, None);

    let mut url = installed_with(
        "0.3.8",
        "4f67e7c7aec515191b6e5de63db2ed3067d50537f18e620eae2f90b06e422ba4",
    );
    url.registered = entry.registered;
    save(&state, url.clone()).await;
    let blocked = inspect().await;
    assert_eq!(blocked.state, "unverified");
    assert_eq!(
        blocked.migration_block,
        Some("nova_registration_unverified")
    );
    url.registered.mcp_server_ids.pop();
    save(&state, url).await;
    assert!(serde_json::to_value(inspect().await)
        .unwrap()
        .get("migration_block")
        .is_none());
}

#[cfg(unix)]
#[actix_web::test]
async fn automatic_upgrade_requires_a_verified_older_connector_and_unchanged_mcp() {
    use super::super::OfficialRelease;

    let (_dir, state, mut catalog, mut entry) = fixture("exit 1").await;
    assert!(legacy_registration_for(
        &state,
        &entry,
        &catalog,
        "macos",
        &catalog.connectors[0].version
    )
    .await
    .is_none());
    catalog
        .connectors
        .insert(0, receipt("0.3.2", &"1".repeat(64), &"2".repeat(64)));
    let registration = legacy_registration_for(
        &state,
        &entry,
        &catalog,
        "macos",
        &catalog.connectors[0].version,
    )
    .await
    .unwrap();
    assert_eq!(registration.prompts[0].content, "Verified previous default");
    let expected = registration.servers;
    let live = state.config.read().await.mcp.servers.clone();
    assert!(OfficialRelease::nova_servers_match(&live, &expected));
    assert!(!OfficialRelease::nova_servers_match(&live[..1], &expected));

    let mut edited = live.clone();
    edited[0].enabled = false;
    assert!(!OfficialRelease::nova_servers_match(&edited, &expected));
    edited = live.clone();
    edited[1].enabled = true;
    assert!(!OfficialRelease::nova_servers_match(&edited, &expected));
    edited = live.clone();
    edited[0].denied_tools.push("test".into());
    assert!(!OfficialRelease::nova_servers_match(&edited, &expected));
    edited = live.clone();
    let TransportConfig::Stdio(config) = &mut edited[0].transport else {
        unreachable!()
    };
    config.env_encrypted.insert("CUSTOM".into(), "value".into());
    assert!(!OfficialRelease::nova_servers_match(&edited, &expected));
    edited = live.clone();
    edited.push(live[0].clone());
    assert!(!OfficialRelease::nova_servers_match(&edited, &expected));
    edited[2].id = "unrelated".into();
    assert!(OfficialRelease::nova_servers_match(&edited, &expected));

    let original = entry.clone();
    entry.registered.mcp_server_ids.pop();
    assert!(legacy_registration_for(
        &state,
        &entry,
        &catalog,
        "macos",
        &catalog.connectors[0].version
    )
    .await
    .is_none());
    entry = original.clone();
    entry.status = PluginInstallStatus::Installing;
    assert!(legacy_registration_for(
        &state,
        &entry,
        &catalog,
        "macos",
        &catalog.connectors[0].version
    )
    .await
    .is_none());
    entry = original.clone();
    let PluginSource::Url { signed_by, .. } = &mut entry.source else {
        unreachable!()
    };
    *signed_by = None;
    assert!(legacy_registration_for(
        &state,
        &entry,
        &catalog,
        "macos",
        &catalog.connectors[0].version
    )
    .await
    .is_none());
    tokio::fs::write(original.plugin_dir.join("bin/macos/nova"), b"modified")
        .await
        .unwrap();
    assert!(legacy_registration_for(
        &state,
        &original,
        &catalog,
        "macos",
        &catalog.connectors[0].version
    )
    .await
    .is_none());
}

#[test]
fn reviewed_catalog_uses_immutable_release_urls_and_valid_digests() {
    let catalog = accepted_catalog();
    assert_eq!(catalog.connectors[0].version, "0.3.3");
    assert_eq!(catalog.connectors[1].version, "0.3.2");
    assert_eq!(
        catalog.app.as_ref().unwrap().version,
        catalog.connectors[0].version
    );
    let version = |release: &ConnectorRelease| {
        release
            .version
            .split('.')
            .map(|part| part.parse::<u64>().unwrap())
            .collect::<Vec<_>>()
    };
    assert!(catalog
        .connectors
        .windows(2)
        .all(|pair| version(&pair[0]) >= version(&pair[1])));
    // The catalog is a receipt list, so one version may legitimately repeat after
    // a re-cut release — but each receipt must stay distinct or `receipt_for`
    // could not tell the installed bytes apart.
    let mut seen = std::collections::BTreeSet::new();
    for release in &catalog.connectors {
        assert_eq!(
            release.bundle_url,
            format!(
                "https://github.com/bigduu/Nova/releases/download/v{0}/nova-plugin-v{0}.tar.gz",
                release.version
            )
        );
        assert!(
            seen.insert((&release.version, &release.bundle_sha256)),
            "duplicate receipt for {} with the same bundle digest",
            release.version
        );
        for hash in std::iter::once(&release.bundle_sha256)
            .chain(std::iter::once(&release.manifest_sha256))
            .chain(release.executable_sha256.values())
        {
            assert_eq!(hash.len(), 64);
            assert!(hash.bytes().all(|byte| byte.is_ascii_hexdigit()));
        }
    }
    if let Some(artifact) = catalog.app {
        assert!(valid_artifact(&artifact));
    }
    let mut invalid = artifact();
    invalid.url = "https://example.invalid/latest.zip".into();
    assert!(!valid_artifact(&invalid));
    invalid = artifact();
    invalid.signing = "local_self_signed".into();
    assert!(!valid_artifact(&invalid));
    invalid = artifact();
    invalid.version = "0.3.1-rc.1".into();
    assert!(!valid_artifact(&invalid));
}

#[test]
fn desktop_proof_matches_installer_resolution_without_accepting_path_aliases() {
    let manifest: PluginManifest = serde_json::from_value(serde_json::json!({
        "id":"nova","name":"Fixture Nova","version":"0.3.1","provides":{"mcp_servers":[
            {"id":"nova","transport":{"type":"stdio","command":"${platform_bin}","args":["mcp"]}}
        ]}
    }))
    .unwrap();
    for (os, root, alias) in [
        (
            "windows",
            r"C:\Bamboo\plugins\nova",
            r"\\?\C:\Bamboo\plugins\nova",
        ),
        (
            "macos",
            "/var/bamboo/plugins/nova",
            "/private/var/bamboo/plugins/nova",
        ),
    ] {
        let entry=InstalledPlugin {
            id:"nova".into(),version:"0.3.1".into(),plugin_dir:PathBuf::from(root),
            source:PluginSource::Url {url:"https://github.com/bigduu/Nova/releases/download/v0.3.1/nova-plugin-v0.3.1.tar.gz".into(),sha256:Some("a".repeat(64)),signed_by:Some("nova".into()),allow_unverified:false,allow_unsigned:false,allow_untrusted_host:false,insecure:false},
            installed_at:Utc::now(),status:PluginInstallStatus::Installed,
            registered:RegisteredCapabilities {mcp_server_ids:vec!["nova".into()],..Default::default()},
        };
        let desktop = desktop_entry(&manifest).unwrap();
        let mut server = desktop
            .resolve(&entry.plugin_dir, "nova", Platform::parse(os).unwrap())
            .unwrap();
        assert_eq!(
            desktop_server_id(&entry, &manifest, os, &[server.clone()]).as_deref(),
            Some("nova")
        );
        let foreign = desktop
            .resolve(Path::new(alias), "nova", Platform::parse(os).unwrap())
            .unwrap();
        server.transport = foreign.transport;
        assert!(desktop_server_id(&entry, &manifest, os, &[server]).is_none());
    }
}

#[actix_web::test]
async fn http_is_passive_and_rejects_caller_commands_paths_urls_or_flags() {
    let dir = tempfile::tempdir().unwrap();
    let state = state(dir.path()).await;
    let app = http_test::init_service(
        App::new()
            .app_data(state.clone())
            .service(web::scope("/api/v1").service(crate::routes::plugin_scope())),
    )
    .await;
    let response = app.get("/api/v1/plugins/nova/app").await;
    assert_eq!(response.status(), actix_web::http::StatusCode::OK);
    let report: serde_json::Value = http_test::read_body_json(response).await;
    let expected_unavailable = report["install"]["reason"].clone();
    assert_eq!(report["update"]["available"], false);
    for (body, expected) in [
        (serde_json::json!({}), 400),
        (serde_json::json!({"artifact_id":"nova"}), 400),
        (
            serde_json::json!({"artifact_id":"nova","app_version":"0.3.1","path":"/tmp/Nova.app"}),
            400,
        ),
        (
            serde_json::json!({"artifact_id":"nova","app_version":"0.3.1"}),
            409,
        ),
    ] {
        let response = app.post_json("/api/v1/plugins/nova/app/update", body).await;
        assert_eq!(response.status().as_u16(), expected);
        if expected == 409 {
            let error: serde_json::Value = http_test::read_body_json(response).await;
            assert_eq!(error["error"]["reason"], report["update"]["reason"]);
        }
    }
    assert_eq!(report["plugin_id"], "nova");
    assert_eq!(report["connector"]["state"], "missing");
    assert!(report["app"].is_null());
    assert!(report["desktop_server_id"].is_null());
    assert_eq!(report["desktop_readiness"], "not_tested");
    for body in [
        serde_json::json!({"command":"/tmp/nova"}),
        serde_json::json!({"path":"/tmp/Nova.app"}),
        serde_json::json!({"url":"https://example.invalid/app.zip"}),
        serde_json::json!({"insecure":true}),
    ] {
        let response = app
            .post_json("/api/v1/plugins/nova/app/install", body)
            .await;
        assert_eq!(response.status(), actix_web::http::StatusCode::BAD_REQUEST);
    }
    let response = app
        .post_json("/api/v1/plugins/nova/app/install", serde_json::json!({}))
        .await;
    assert_eq!(response.status(), actix_web::http::StatusCode::CONFLICT);
    let error: serde_json::Value = http_test::read_body_json(response).await;
    assert_eq!(error["error"]["reason"], expected_unavailable);
    assert!(!state.app_data_dir.join("plugins/installed.json").exists());
}

#[cfg(unix)]
#[actix_web::test]
async fn missing_success_is_capability_and_install_eligibility_not_desktop_readiness() {
    let (_dir, state, catalog, _entry) = fixture(&format!("printf '%s\\n' '{}'", missing())).await;
    let before = serde_json::to_value(&state.config.read().await.mcp).unwrap();
    let report = inspect_locked(&state, mac(), &catalog)
        .await
        .unwrap()
        .report;
    assert_eq!(report.connector.state, "verified");
    assert!(report.capability.supported);
    assert!(report.install.available);
    assert_eq!(report.app.unwrap().state, AppStateKind::Missing);
    assert_eq!(report.desktop_server_id.as_deref(), Some("nova"));
    assert_eq!(report.desktop_readiness, "not_tested");
    assert_eq!(
        serde_json::to_value(&state.config.read().await.mcp).unwrap(),
        before
    );
}

/// Accepting a re-cut release must not invalidate an installation that was
/// verified against the previous bytes. Published first, a version-only lookup
/// would select the newer receipt and then reject the installed manifest and
/// binary — turning a working install into `unverified_install`.
#[cfg(unix)]
#[actix_web::test]
async fn accepting_a_newer_receipt_keeps_an_existing_install_verified() {
    let (_dir, state, mut catalog, _entry) =
        fixture(&format!("printf '%s\\n' '{}'", missing())).await;
    let mut newer = catalog.connectors[0].clone();
    newer.bundle_sha256 = "1".repeat(64);
    newer.manifest_sha256 = "2".repeat(64);
    newer
        .executable_sha256
        .insert("macos".into(), "3".repeat(64));
    catalog.connectors.insert(0, newer);

    let report = inspect_locked(&state, mac(), &catalog)
        .await
        .unwrap()
        .report;
    assert_eq!(report.connector.state, "verified");
    assert!(report.capability.supported);
    assert_eq!(report.desktop_server_id.as_deref(), Some("nova"));
}

#[actix_web::test]
async fn cancelled_queued_operation_drops_work_without_acquiring_the_plugin_lock() {
    let dir = tempfile::tempdir().unwrap();
    let state = state(dir.path()).await;
    let installer = ServerPluginInstaller::new(state.clone());
    let held = installer.begin_operation().await;
    let (started, mut start) = tokio::sync::oneshot::channel();
    let (finish, completion) = tokio::sync::oneshot::channel::<()>();
    let mut request = Box::pin(run_owned_operation(state, async move {
        started.send(()).unwrap();
        completion.await.unwrap();
    }));
    assert!(futures::poll!(request.as_mut()).is_pending());
    drop(request);
    assert!(finish.is_closed(), "cancelled queued work must be dropped");
    assert!(matches!(
        start.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    ));
    drop(held);
    let _following = tokio::time::timeout(Duration::from_secs(2), installer.begin_operation())
        .await
        .expect("cancelled queued work must not retain a plugin-lock waiter");
}

#[actix_web::test]
async fn started_operation_keeps_plugin_lock_after_request_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let state = state(dir.path()).await;
    let installer = ServerPluginInstaller::new(state.clone());
    // Force the first poll to queue on the real operation lock.
    let held = installer.begin_operation().await;
    let (started, start) = tokio::sync::oneshot::channel();
    let (finish, completion) = tokio::sync::oneshot::channel::<()>();
    let mut request = Box::pin(run_owned_operation(state, async move {
        started.send(()).unwrap();
        completion.await.unwrap();
    }));
    assert!(futures::poll!(request.as_mut()).is_pending());
    drop(held);
    // A queued request must keep being polled until its operation starts;
    // waiting only on `start` would leave it suspended at lock acquisition.
    within_secs(2, async {
        tokio::select! {
            started = start => started.unwrap(),
            result = request.as_mut() => panic!("operation completed before its start handshake: {result:?}"),
        }
    }).await;
    drop(request);
    assert!(
        !finish.is_closed(),
        "started work must retain owned cleanup"
    );
    let mut following = Box::pin(installer.begin_operation());
    assert!(futures::poll!(following.as_mut()).is_pending());
    finish.send(()).unwrap();
    let _following = tokio::time::timeout(Duration::from_secs(2), following)
        .await
        .expect("completed owned work must release the plugin lock");
}

#[cfg(unix)]
#[actix_web::test]
async fn existing_app_or_absent_accepted_artifact_never_enables_installation() {
    let report = r#"{"success":true,"state":"installed","message":"Existing","next_action":"Open manually","path":"/fixture/Nova.app","version":"0.3.1","signing":"ad_hoc","development":true,"connector_compatible":true}"#;
    let (_dir, state, mut catalog, _entry) = fixture(&format!("printf '%s\\n' '{report}'")).await;
    let status = inspect_locked(&state, mac(), &catalog)
        .await
        .unwrap()
        .report;
    assert!(status.capability.supported);
    assert!(!status.install.available);
    assert_eq!(status.install.reason, Some("app_not_missing"));
    assert_eq!(status.desktop_readiness, "not_tested");
    assert!(status.launch_result.is_none());
    assert!(serde_json::to_value(&status)
        .unwrap()
        .get("launch_result")
        .is_none());
    assert_eq!(
        install_downloaded(
            &state,
            mac(),
            &catalog,
            catalog.app.as_ref().unwrap(),
            &state.app_data_dir.join("unused.zip")
        )
        .await
        .err()
        .unwrap(),
        "app_not_missing"
    );
    // Simulate a host-authorized target without consulting a real Applications folder.
    let mut available = status;
    available.update = Availability {
        available: true,
        reason: None,
    };
    let mut request = update::AppUpdateRequest {
        artifact_id: "different".into(),
        app_version: "0.3.0".into(),
    };
    assert_eq!(request.check(&available).err(), Some("artifact_changed"));
    request.artifact_id = artifact().artifact_id;
    assert_eq!(request.check(&available).err(), Some("app_changed"));
    request.app_version = "0.3.1".into();
    assert!(request.check(&available).is_ok());
    catalog.app = None;
    let status = inspect_locked(&state, mac(), &catalog)
        .await
        .unwrap()
        .report;
    assert_eq!(status.install.reason, Some("artifact_unavailable"));
}

#[cfg(unix)]
#[actix_web::test]
async fn unsupported_host_never_executes_even_an_accepted_package() {
    let (_dir, state, catalog, _entry) = fixture("exit 66").await;
    for host in [
        Host::for_platform("windows", "x86_64"),
        Host::for_platform("linux", "x86_64"),
    ] {
        let status = inspect_locked(&state, host, &catalog).await.unwrap().report;
        if status.host.os == "linux" {
            assert!(status.npm_version.is_none());
        }
        assert!(!status.capability.supported);
        assert!(status.app.is_none());
        assert!(!status.install.available);
        assert_eq!(status.capability.reason, status.host.reason);
    }
}

#[cfg(unix)]
#[actix_web::test]
async fn incomplete_foreign_unsigned_or_bypassed_provenance_never_executes() {
    let (_dir, state, catalog, original) = fixture("exit 66").await;
    let mut variants = Vec::new();
    let mut entry = original.clone();
    entry.status = PluginInstallStatus::Installing;
    variants.push(entry);
    let mut entry = original.clone();
    entry.plugin_dir = entry.plugin_dir.join("foreign");
    variants.push(entry);
    for key in [
        "url",
        "sha256",
        "signed_by",
        "allow_unverified",
        "allow_unsigned",
        "allow_untrusted_host",
        "insecure",
    ] {
        let mut entry = original.clone();
        if let PluginSource::Url {
            url,
            sha256,
            signed_by,
            allow_unverified,
            allow_unsigned,
            allow_untrusted_host,
            insecure,
        } = &mut entry.source
        {
            match key {
                "url" => *url = "https://example.invalid/foreign.tar.gz".into(),
                "sha256" => *sha256 = None,
                "signed_by" => *signed_by = None,
                "allow_unverified" => *allow_unverified = true,
                "allow_unsigned" => *allow_unsigned = true,
                "allow_untrusted_host" => *allow_untrusted_host = true,
                _ => *insecure = true,
            }
        }
        variants.push(entry);
    }
    for entry in variants {
        save(&state, entry).await;
        let status = inspect_locked(&state, mac(), &catalog)
            .await
            .unwrap()
            .report;
        assert_ne!(status.connector.state, "verified");
        assert!(status.app.is_none());
        assert!(status.desktop_server_id.is_none());
        assert!(!status.install.available);
    }
}

#[cfg(unix)]
#[actix_web::test]
async fn tampered_managed_manifest_or_executable_prevents_cli_execution() {
    for filename in ["plugin.json", "bin/macos/nova"] {
        let (_dir, state, catalog, entry) = fixture("exit 66").await;
        tokio::fs::write(entry.plugin_dir.join(filename), b"tampered")
            .await
            .unwrap();
        let status = inspect_locked(&state, mac(), &catalog)
            .await
            .unwrap()
            .report;
        assert_eq!(status.connector.state, "unverified");
        assert!(status.app.is_none());
        assert!(!status.install.available);
    }
}

#[cfg(unix)]
#[actix_web::test]
async fn verified_snapshot_executes_original_bytes_despite_managed_path_replacement() {
    use std::os::unix::fs::PermissionsExt;
    for atomic in [true, false] {
        let (_dir, state, catalog, entry) =
            fixture(&format!("printf '%s\\n' '{}'", missing())).await;
        let (verified, _) = validated_cli(&state, &entry, &catalog.connectors[0], "macos")
            .await
            .unwrap();
        let snapshot = verified.executable.clone();
        let private = verified._temporary.path().to_path_buf();
        assert_eq!(
            std::fs::metadata(&private).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&snapshot).unwrap().permissions().mode() & 0o777,
            0o500
        );
        let command = entry.plugin_dir.join("bin/macos/nova");
        let marker = state.app_data_dir.join("unverified-executed");
        let replacement = if atomic {
            command.with_extension("replacement")
        } else {
            command.clone()
        };
        script(
            &replacement,
            &format!(": > {}; printf '%s\\n' '{}'", quoted(&marker), missing()),
        )
        .await;
        if atomic {
            tokio::fs::rename(&replacement, &command).await.unwrap();
        }
        let report = run_cli(
            &verified,
            &["app".into(), "status".into()],
            STATUS_TIMEOUT,
            false,
        )
        .await
        .unwrap();
        assert_eq!(report.state, AppStateKind::Missing);
        assert!(
            !marker.exists(),
            "the replaced managed executable must never run"
        );
        assert!(
            validated_cli(&state, &entry, &catalog.connectors[0], "macos")
                .await
                .is_err()
        );
        drop(verified);
        assert!(!snapshot.exists());
        assert!(!private.exists());
    }
}

#[cfg(unix)]
#[actix_web::test]
async fn nonexecutable_file_and_fifo_fail_validation_without_blocking() {
    use std::os::unix::{ffi::OsStrExt, fs::PermissionsExt};
    let (_dir, state, catalog, entry) = fixture("exit 66").await;
    let command = entry.plugin_dir.join("bin/macos/nova");
    tokio::fs::set_permissions(&command, std::fs::Permissions::from_mode(0o600))
        .await
        .unwrap();
    assert!(
        validated_cli(&state, &entry, &catalog.connectors[0], "macos")
            .await
            .is_err()
    );
    tokio::fs::remove_file(&command).await.unwrap();
    let fifo = std::ffi::CString::new(command.as_os_str().as_bytes()).unwrap();
    // SAFETY: fifo is a live NUL-terminated path inside this test's temporary directory.
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    assert!(tokio::time::timeout(
        Duration::from_secs(1),
        validated_cli(&state, &entry, &catalog.connectors[0], "macos")
    )
    .await
    .expect("FIFO open must not block")
    .is_err());
}

#[tokio::test]
async fn snapshot_creation_failure_removes_its_owned_private_files() {
    let temporary = tempfile::tempdir().unwrap();
    let private = temporary.path().to_path_buf();
    tokio::fs::write(
        private.join(if cfg!(windows) { "nova.exe" } else { "nova" }),
        b"occupied",
    )
    .await
    .unwrap();
    assert!(VerifiedCli::snapshot(b"must not overwrite", temporary)
        .await
        .is_err());
    assert!(!private.exists());
}

#[cfg(unix)]
#[test]
fn install_arguments_preserve_non_utf8_temporary_archive_paths() {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};

    let bytes = b"/private/tmp/tmp-\xff/Nova.zip";
    let archive = PathBuf::from(OsString::from_vec(bytes.to_vec()));
    assert!(archive.to_str().is_none());

    let arguments = install_arguments(&artifact(), &archive);
    assert_eq!(arguments[3].as_os_str().as_bytes(), bytes);
}

#[cfg(unix)]
#[actix_web::test]
async fn symlinked_managed_directory_or_binary_is_not_package_owned() {
    use std::os::unix::fs::symlink;
    for relative in ["bin/macos", "bin/macos/nova"] {
        let (dir, state, catalog, entry) = fixture("exit 66").await;
        let original = entry.plugin_dir.join(relative);
        let foreign = dir.path().join("foreign");
        tokio::fs::rename(&original, &foreign).await.unwrap();
        symlink(&foreign, &original).unwrap();
        let status = inspect_locked(&state, mac(), &catalog)
            .await
            .unwrap()
            .report;
        assert_eq!(status.connector.state, "unverified");
        assert!(status.app.is_none());
    }
}

#[cfg(unix)]
#[actix_web::test]
async fn removed_publisher_or_source_trust_fails_closed_even_if_generic_enforcement_is_off() {
    let (_dir, state, catalog, _entry) = fixture("exit 66").await;
    let original = state.config.read().await.plugin_trust.clone();
    for publisher in [true, false] {
        let mut trust = original.clone();
        trust.enforcement = bamboo_config::PluginTrustEnforcement::Off;
        if publisher {
            trust.publisher_mode = bamboo_config::PublisherMode::Explicit;
            trust.trusted_keys.clear();
        } else {
            trust.trusted_hosts.clear();
        }
        state.config.write().await.plugin_trust = trust;
        let status = inspect_locked(&state, mac(), &catalog)
            .await
            .unwrap()
            .report;
        assert_eq!(
            status.connector.reason,
            Some(if publisher {
                "publisher_not_trusted"
            } else {
                "source_not_trusted"
            })
        );
        assert!(status.app.is_none());
        assert!(!status.install.available);
    }
}

#[cfg(unix)]
#[actix_web::test]
async fn only_exact_registered_desktop_server_is_returned_for_reconnect() {
    let (_dir, state, catalog, mut entry) =
        fixture(&format!("printf '%s\\n' '{}'", missing())).await;
    let original = state.config.read().await.mcp.servers.clone();
    for variant in 0..6 {
        let mut servers = original.clone();
        match variant {
            0 => servers.retain(|server| server.id != "nova"),
            1 => servers.push(servers[0].clone()),
            2 => servers[0].enabled = false,
            3 => {
                if let TransportConfig::Stdio(config) = &mut servers[0].transport {
                    config.command = "/tmp/foreign/nova".into();
                }
            }
            4 => {
                if let TransportConfig::Stdio(config) = &mut servers[0].transport {
                    config.args = vec!["chrome".into()];
                }
            }
            _ => {
                if let TransportConfig::Stdio(config) = &mut servers[0].transport {
                    config.env.insert("INJECT".into(), "value".into());
                }
            }
        }
        state.config.write().await.mcp.servers = servers;
        let report = inspect_locked(&state, mac(), &catalog)
            .await
            .unwrap()
            .report;
        assert!(report.capability.supported);
        assert!(report.desktop_server_id.is_none());
    }
    state.config.write().await.mcp.servers = original;
    entry.registered.mcp_server_ids = vec!["nova-chrome-devtools".into()];
    save(&state, entry).await;
    assert!(inspect_locked(&state, mac(), &catalog)
        .await
        .unwrap()
        .report
        .desktop_server_id
        .is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn legacy_requires_known_legacy_receipt_and_actual_app_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let command = dir.path().join("nova");
    script(
        &command,
        "printf \"error: unrecognized subcommand 'app'\\n\" >&2; exit 2",
    )
    .await;
    assert_eq!(
        run_fixture(&command, &[], STATUS_TIMEOUT, true)
            .await
            .unwrap_err(),
        "legacy_cli_unavailable"
    );
    assert_eq!(
        run_fixture(&command, &[], STATUS_TIMEOUT, false)
            .await
            .unwrap_err(),
        "invalid_report"
    );
    script(&command, "printf 'not JSON'; exit 0").await;
    assert_eq!(
        run_fixture(&command, &[], STATUS_TIMEOUT, true)
            .await
            .unwrap_err(),
        "invalid_report"
    );
    tokio::fs::remove_file(&command).await.unwrap();
    assert_eq!(
        run_fixture(&command, &[], STATUS_TIMEOUT, true)
            .await
            .unwrap_err(),
        "status_failed"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn malformed_inconsistent_or_permission_claiming_reports_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let command = dir.path().join("nova");
    for report in [
        r#"{"success":true,"state":"installed","message":"yes","next_action":"open"}"#,
        r#"{"success":true,"state":"missing","message":"yes","next_action":"open","permission_ready":true}"#,
        r#"{"success":true,"state":"error","message":"yes","next_action":"open"}"#,
        r#"{"success":true,"state":"missing","message":"","next_action":"open"}"#,
        r#"{"success":true,"state":"missing","message":"yes","next_action":"open","signing":"notarized"}"#,
    ] {
        script(&command, &format!("printf '%s\\n' '{report}'")).await;
        assert_eq!(
            run_fixture(&command, &[], STATUS_TIMEOUT, false)
                .await
                .unwrap_err(),
            "invalid_report"
        );
    }
    script(&command, &format!("printf '%s\\n' '{}'; exit 1", missing())).await;
    assert_eq!(
        run_fixture(&command, &[], STATUS_TIMEOUT, false)
            .await
            .unwrap_err(),
        "invalid_report"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn exit_observation_holds_the_leader_and_nonchild_is_an_error() {
    let mut command = tokio::process::Command::new("/bin/sh");
    command
        .args(["-c", "exit 7"])
        .process_group(0)
        .kill_on_drop(false);
    let mut owned = ProcessGroup {
        child: command.spawn().unwrap(),
        armed: true,
    };
    within_secs(2, owned.wait_without_reaping()).await.unwrap();
    assert!(observe_exit(owned.child.id().unwrap()).unwrap());
    owned.stop().unwrap();
    assert!(!owned.armed);
    assert_eq!(owned.child.wait().await.unwrap().code(), Some(7));
    assert!(owned.child.id().is_none());
    assert_eq!(
        observe_exit(std::process::id()).unwrap_err().raw_os_error(),
        Some(libc::ECHILD)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn successful_leader_exit_still_cleans_up_its_background_child() {
    let dir = tempfile::tempdir().unwrap();
    let command = dir.path().join("nova");
    let marker = dir.path().join("surviving-child");
    script(
        &command,
        &format!(
            "(sleep 1; printf survived > {}) >/dev/null 2>&1 &\nprintf '%s\\n' '{}'\nexit 0",
            quoted(&marker),
            missing()
        ),
    )
    .await;
    assert!(
        run_fixture(&command, &[], STATUS_TIMEOUT, false)
            .await
            .unwrap()
            .success
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!marker.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn cancellation_cleans_up_the_unreaped_leader_and_child() {
    let dir = tempfile::tempdir().unwrap();
    let command = dir.path().join("nova");
    let started = dir.path().join("started");
    let marker = dir.path().join("surviving-child");
    script(
        &command,
        &format!(
            "(sleep 1; printf survived > {}) &\nprintf '%s' \"$$\" > {}\nexit 0",
            quoted(&marker),
            quoted(&started)
        ),
    )
    .await;
    let task = tokio::spawn(async move { run_fixture(&command, &[], STATUS_TIMEOUT, false).await });
    within_secs(2, async {
        loop {
            let pid = tokio::fs::read_to_string(&started)
                .await
                .ok()
                .and_then(|raw| raw.parse::<u32>().ok());
            if pid.is_some_and(|pid| observe_exit(pid).unwrap()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!marker.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn output_limits_and_timeout_clean_up_the_owned_process_group() {
    let dir = tempfile::tempdir().unwrap();
    let command = dir.path().join("nova");
    script(&command,"while :; do printf 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'; done").await;
    assert_eq!(
        run_fixture(&command, &[], STATUS_TIMEOUT, false)
            .await
            .unwrap_err(),
        "invalid_report"
    );
    let marker = dir.path().join("surviving-child");
    script(
        &command,
        &format!("(sleep 1; printf 'survived' > {}) &\nwait", quoted(&marker)),
    )
    .await;
    assert_eq!(
        run_fixture(&command, &[], Duration::from_millis(100), false)
            .await
            .unwrap_err(),
        "status_timeout"
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!marker.exists());
}

#[tokio::test]
async fn bounded_download_verifies_bytes_and_keeps_the_archive_private_and_temporary() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"fixture archive".to_vec()))
        .mount(&server)
        .await;
    let response = reqwest::get(server.uri()).await.unwrap();
    let (temporary, archive) = save_archive(response, &artifact().sha256, 64)
        .await
        .unwrap();
    assert_eq!(tokio::fs::read(&archive).await.unwrap(), b"fixture archive");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(temporary.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o077,
            0
        );
        assert_eq!(
            std::fs::metadata(&archive).unwrap().permissions().mode() & 0o077,
            0
        );
    }
    drop(temporary);
    assert!(!archive.exists());
    assert_eq!(
        save_archive(
            reqwest::get(server.uri()).await.unwrap(),
            &"0".repeat(64),
            64
        )
        .await
        .unwrap_err(),
        "archive_checksum_mismatch"
    );
    assert_eq!(
        save_archive(
            reqwest::get(server.uri()).await.unwrap(),
            &artifact().sha256,
            4
        )
        .await
        .unwrap_err(),
        "download_too_large"
    );
}

#[tokio::test]
async fn chunked_download_cannot_evade_the_size_limit() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let sender = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0u8; 1024];
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut filled = 0;
            while !request[..filled].windows(4).any(|part| part == b"\r\n\r\n") {
                assert!(
                    filled < request.len(),
                    "fixture request headers exceed the buffer"
                );
                let received = stream.read(&mut request[filled..]).await.unwrap();
                assert!(
                    received > 0,
                    "fixture connection closed before the header delimiter"
                );
                filled += received;
            }
        })
        .await
        .expect("fixture should receive complete request headers");
        stream.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n8\r\nabcdefgh\r\n8\r\nijklmnop\r\n0\r\n\r\n").await.unwrap();
    });
    let response = reqwest::get(format!("http://{address}")).await.unwrap();
    assert!(response.content_length().is_none());
    assert_eq!(
        save_archive(response, &digest(b"abcdefghijklmnop"), 10)
            .await
            .unwrap_err(),
        "download_too_large"
    );
    sender.await.unwrap();
}

#[cfg(unix)]
#[actix_web::test]
async fn fixed_install_arguments_are_followed_by_fresh_structured_confirmation() {
    let (_dir, state, mut catalog, entry) = fixture("exit 66").await;
    let marker = state.app_data_dir.join("installed-marker");
    let arguments = state.app_data_dir.join("install-arguments");
    let installed = r#"{"success":true,"state":"installed","message":"Installed","next_action":"Open manually and grant permissions","path":"/fixture/Nova.app","version":"0.3.1","signing":"ad_hoc","development":true,"connector_compatible":true}"#;
    let body=format!("if [ \"$2\" = install ]; then\n  printf '%s\\n' \"$@\" > {}\n  : > {}\nfi\nif [ -e {} ]; then printf '%s\\n' '{}'; else printf '%s\\n' '{}'; fi",quoted(&arguments),quoted(&marker),quoted(&marker),installed,missing());
    let binary = script(&entry.plugin_dir.join("bin/macos/nova"), &body).await;
    catalog.connectors[0]
        .executable_sha256
        .insert("macos".into(), digest(&binary));
    let archive = state.app_data_dir.join("private-fixture.zip");
    tokio::fs::write(&archive, b"fixture archive")
        .await
        .unwrap();
    let installer = ServerPluginInstaller::new(state.clone());
    let _guard = installer.begin_operation().await;
    let report = install_downloaded(
        &state,
        mac(),
        &catalog,
        catalog.app.as_ref().unwrap(),
        &archive,
    )
    .await
    .unwrap();
    let args = tokio::fs::read_to_string(arguments).await.unwrap();
    assert_eq!(
        args.lines().collect::<Vec<_>>(),
        vec![
            "app",
            "install",
            "--archive",
            archive.to_str().unwrap(),
            "--sha256",
            &artifact().sha256,
            "--local-sign"
        ]
    );
    assert_eq!(report.app.unwrap().state, AppStateKind::Installed);
    assert_eq!(report.desktop_server_id.as_deref(), Some("nova"));
    assert_eq!(report.desktop_readiness, "not_tested");
    assert!(!report.install.available);
}

#[cfg(unix)]
#[actix_web::test]
async fn download_time_policy_and_binary_changes_are_rechecked_before_install() {
    let (_dir, state, catalog, entry) = fixture(&format!("printf '%s\\n' '{}'", missing())).await;
    let artifact = catalog.app.as_ref().unwrap();
    let archive = state.app_data_dir.join("fixture.zip");
    state
        .config
        .write()
        .await
        .plugin_trust
        .revoke_official_publisher("nova");
    assert_eq!(
        install_downloaded(&state, mac(), &catalog, artifact, &archive)
            .await
            .err()
            .unwrap(),
        "publisher_not_trusted"
    );
    state.config.write().await.plugin_trust = PluginTrustConfig::default();
    tokio::fs::write(
        entry.plugin_dir.join("bin/macos/nova"),
        b"tampered after download",
    )
    .await
    .unwrap();
    assert_eq!(
        install_downloaded(&state, mac(), &catalog, artifact, &archive)
            .await
            .err()
            .unwrap(),
        "unverified_install"
    );
}

#[cfg(unix)]
#[actix_web::test]
async fn install_exit_success_cannot_replace_fresh_installed_confirmation() {
    let installed = r#"{"success":true,"state":"installed","message":"Installed","next_action":"Open manually","path":"/fixture/Nova.app","version":"0.3.1","signing":"ad_hoc","development":true,"connector_compatible":true}"#;
    let body = format!(
        "if [ \"$2\" = install ]; then printf '%s\\n' '{installed}'; else printf '%s\\n' '{}'; fi",
        missing()
    );
    let (_dir, state, catalog, _entry) = fixture(&body).await;
    assert_eq!(
        install_downloaded(
            &state,
            mac(),
            &catalog,
            catalog.app.as_ref().unwrap(),
            &state.app_data_dir.join("fixture.zip")
        )
        .await
        .err()
        .unwrap(),
        "install_unconfirmed"
    );
}

#[cfg(unix)]
#[actix_web::test]
async fn already_installed_is_reported_without_retrying_or_replacing_the_app() {
    let existing = r#"{"success":false,"state":"already_installed","message":"Existing app","next_action":"Inspect manually"}"#;
    let body=format!("if [ \"$2\" = install ]; then printf '%s\\n' '{existing}'; exit 1; else printf '%s\\n' '{}'; fi",missing());
    let (_dir, state, catalog, _entry) = fixture(&body).await;
    assert_eq!(
        install_downloaded(
            &state,
            mac(),
            &catalog,
            catalog.app.as_ref().unwrap(),
            &state.app_data_dir.join("fixture.zip")
        )
        .await
        .err()
        .unwrap(),
        "already_installed"
    );
}

mod lifecycle_tests;

#[cfg(target_os = "linux")]
mod spawn_busy;
