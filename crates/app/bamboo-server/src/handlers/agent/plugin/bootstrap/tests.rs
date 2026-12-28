use super::*;

pub(super) fn release(id: &'static str) -> Release {
    Release {
        distribution: None,
        id,
        version: "1.0.0".into(),
        manifest_sha256: "b".repeat(64),
        executable_sha256: "c".repeat(64),
        sha256: "a".repeat(64),
    }
}

#[test]
fn strict_install_is_pinned_to_one_allowed_publisher_even_in_manual_off_mode() {
    for (id, name) in [("nova", "nova"), ("jiandu", "jiandu-plugin")] {
        let mut policy = PluginTrustConfig {
            enforcement: PluginTrustEnforcement::Off,
            ..Default::default()
        };
        let release = release(id);
        let strict = release.strict_policy(&policy).unwrap();
        assert!(!strict.enforcement_is_off());
        let keys = strict.effective_trusted_keys();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].label, format!("{id} (bigduu official)"));
        assert!(matches!(release.input(), PluginSourceInput::Npm {
            package, version
        } if package == format!("@bigduu/{name}") && version == release.version));
        let npm_only = PluginTrustConfig {
            trusted_hosts: vec![format!("registry.npmjs.org/@bigduu/{name}/-/")],
            ..Default::default()
        };
        assert!(release.strict_policy(&npm_only).is_some());
        assert!(!strict.is_host_trusted("https://github.com/bigduu/Nova/"));
        policy.revoke_official_publisher(id);
        assert!(release.strict_policy(&policy).is_none());
        let mut explicit = PluginTrustConfig {
            publisher_mode: PublisherMode::Explicit,
            ..Default::default()
        };
        assert!(release.strict_policy(&explicit).is_none());
        explicit.trusted_keys = keys;
        explicit.trusted_hosts.clear();
        assert!(release.strict_policy(&explicit).is_none());
    }
}

#[test]
fn desktop_legacy_defaults_allow_only_the_selected_signed_mirror() {
    let old: PluginTrustConfig = serde_json::from_value(serde_json::json!({
        "trusted_hosts":["github.com/bigduu/"], "trusted_keys":[],
        "publisher_mode":"follow_defaults", "revoked_publishers":{}, "enforcement":"strict"
    }))
    .unwrap();
    let url = |id: &str| PluginTrustConfig::official_npm_url(id, "1.0.0");
    for (id, other) in [("nova", "jiandu"), ("jiandu", "nova")] {
        let target = release(id);
        let scoped = target.strict_policy(&old).unwrap();
        assert!(scoped.is_host_trusted(&url(id)));
        assert!(!scoped.is_host_trusted(&url(other)));
        assert!(!old.is_host_trusted(&url(id)));
        let mut custom = old.clone();
        custom.trusted_hosts.push("example.org/".into());
        assert!(target.strict_policy(&custom).is_none());
        let mut edited = old.clone();
        assert!(edited.revoke_official_publisher("magpie"));
        assert!(target.strict_policy(&edited).is_some());
        edited.set_publisher_mode(PublisherMode::Explicit);
        assert!(target.strict_policy(&edited).is_some());
        assert!(edited.revoke_official_publisher(id));
        assert!(target.strict_policy(&edited).is_none());
        assert!(release(other).strict_policy(&edited).is_some());
        assert!(!edited.is_host_trusted(&url(id)));
    }
}

pub(super) async fn isolated_state(root: &std::path::Path) -> web::Data<AppState> {
    let mut state = AppState::new(root.join("home")).await.unwrap();
    state.wait_for_boot_reconcile_services().await;
    state.stop_config_watcher_for_test();
    web::Data::new(state)
}

#[actix_web::test]
async fn installs_absent_connectors_once_and_preserves_unmanaged_installs() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let plugins = state.app_data_dir.join("plugins");
    for id in ["jiandu", "nova"] {
        // Exercise the real staging and activation transaction without fetching
        // artifacts or invoking an external service in unit tests.
        let source = dir.path().join(id);
        tokio::fs::create_dir_all(&source).await.unwrap();
        tokio::fs::write(
            source.join("plugin.json"),
            serde_json::json!({
                "id": id, "name": id, "version": "1.0.0", "provides": {}
            })
            .to_string(),
        )
        .await
        .unwrap();
        let release = release(id);
        let input = PluginSourceInput::LocalDir(source.clone());
        release.ensure(&state, input.clone()).await.unwrap();
        assert!(plugins.join(id).join("plugin.json").is_file());
        let before = tokio::fs::read(plugins.join("installed.json"))
            .await
            .unwrap();
        tokio::fs::remove_file(source.join("plugin.json"))
            .await
            .unwrap();
        release.ensure(&state, input).await.unwrap();
        assert_eq!(
            tokio::fs::read(plugins.join("installed.json"))
                .await
                .unwrap(),
            before
        );
    }
    assert_eq!(
        InstalledPlugins::load(&plugins.join("installed.json"))
            .await
            .unwrap()
            .plugins
            .len(),
        2
    );
    state.shutdown().await;
}

#[actix_web::test]
async fn unavailable_desktop_runtime_does_not_block_memory_but_changed_files_do() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let mcp = &state.config_facade.as_ref().unwrap().registry().mcp;
    let release = release("jiandu");
    let installer = ServerPluginInstaller::for_official(state.clone(), &release);
    let guard = installer.begin_operation().await;
    mcp.mark_runtime_degraded("Nova.app is unavailable");
    let primary = mcp.snapshot().source_path.clone();
    assert!(release
        .plan(&state, &installer, &guard)
        .await
        .unwrap()
        .is_some());
    for bytes in [br#"{"jiandu":{"command":"custom"}}"#.as_slice(), b"{"] {
        tokio::fs::write(&primary, bytes).await.unwrap();
        assert!(release
            .plan(&state, &installer, &guard)
            .await
            .unwrap()
            .is_none());
        assert_eq!(tokio::fs::read(&primary).await.unwrap(), bytes);
    }
    drop(guard);
    state.shutdown().await;
}

#[actix_web::test]
async fn managed_nova_single_server_leaves_an_independent_legacy_id_alone() {
    use bamboo_plugin::PluginInstaller;

    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let external: McpServerConfig = serde_json::from_value(serde_json::json!({
        "id":"nova-chrome-devtools", "enabled":false,
        "transport":{"type":"stdio", "command":"my-independent-command"}
    }))
    .unwrap();
    state
        .config
        .write()
        .await
        .mcp
        .servers
        .push(external.clone());
    let source = dir.path().join("nova");
    tokio::fs::create_dir_all(&source).await.unwrap();
    tokio::fs::write(
        source.join("plugin.json"),
        serde_json::json!({
            "id":"nova", "name":"Nova", "version":"1.0.0",
            "provides":{"mcp_servers":[{"id":"nova",
                "transport":{"type":"stdio","command":"/missing-nova-fixture","args":["mcp"]}}]}
        })
        .to_string(),
    )
    .await
    .unwrap();
    release("nova")
        .ensure(&state, PluginSourceInput::LocalDir(source))
        .await
        .unwrap();
    let installer = ServerPluginInstaller::new(state.clone());
    assert_eq!(
        installer.list().await.unwrap()[0].registered.mcp_server_ids,
        ["nova"]
    );
    let servers = state.config.read().await.mcp.servers.clone();
    let desktop = servers.iter().find(|s| s.id == "nova").unwrap();
    assert!(Release::nova_servers_match(
        &servers,
        std::slice::from_ref(desktop)
    ));
    installer.uninstall("nova").await.unwrap();
    assert_eq!(state.config.read().await.mcp.servers, [external]);
    state.shutdown().await;
}

#[actix_web::test]
async fn disabled_mcp_untracked_directory_and_shutdown_skip_before_download() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let plugins = state.app_data_dir.join("plugins");
    let unavailable = PluginSourceInput::LocalDir(dir.path().join("missing-source"));
    state.config.write().await.mcp.servers.push(
        serde_json::from_value(serde_json::json!({
            "id":"nova", "enabled":false,
            "transport":{"type":"stdio", "command":"never-start"}
        }))
        .unwrap(),
    );
    release("nova")
        .ensure(&state, unavailable.clone())
        .await
        .unwrap();
    tokio::fs::create_dir_all(plugins.join("jiandu"))
        .await
        .unwrap();
    release("jiandu")
        .ensure(&state, unavailable.clone())
        .await
        .unwrap();
    state.config.write().await.mcp.servers.clear();
    state.mcp_proxy_shutdown.cancel();
    release("nova").ensure(&state, unavailable).await.unwrap();
    assert!(!plugins.join("installed.json").exists());
    assert!(!plugins.join("nova").exists());
    state.shutdown().await;
}

#[test]
fn automatic_installation_requires_an_explicit_opt_in() {
    for mode in [None, Some(""), Some("unknown"), Some("on-demand")] {
        assert_eq!(Startup::parse(mode, None), Startup::OnDemand);
    }
    assert_eq!(Startup::parse(Some("eager"), None), Startup::Eager);
    assert_eq!(
        Startup::parse(Some("BACKGROUND"), None),
        Startup::Background
    );
    assert_eq!(Startup::parse(Some("offline"), None), Startup::Offline);
    for mode in [None, Some("background"), Some("eager")] {
        assert_eq!(Startup::parse(mode, Some("YES")), Startup::Offline);
    }
}

#[tokio::test]
async fn discovery_runs_before_admission_and_is_consumed_once() {
    let root = tempfile::tempdir().unwrap();
    let (started, local_init) = tokio::sync::oneshot::channel();
    let (admitted, wait) = tokio::sync::oneshot::channel();
    // An accidental fallback to real npm must fail locally.
    let mut policy = PluginTrustConfig::default();
    policy.revoke_official_publisher("jiandu");
    let pending = EarlyLookup::spawn(
        root.path(),
        &policy,
        release("jiandu").into(),
        move |base, _| async move {
            started.send(base.id()).unwrap();
            wait.await.unwrap();
            Ok(release("jiandu"))
        },
    );
    let id = tokio::time::timeout(Duration::from_secs(5), local_init)
        .await
        .expect("lookup waited for admission")
        .unwrap();
    assert_eq!(id, "jiandu");
    assert!(!root.path().join("plugins").exists());
    admitted.send(()).unwrap();
    let found = discover(Some(pending), release(id).into(), &policy)
        .await
        .unwrap();
    assert_eq!(found.id, id);
    assert!(!root.path().join("plugins").exists());
}

#[tokio::test]
async fn policy_change_discards_the_early_result() {
    let dir = tempfile::tempdir().unwrap();
    let mut policy = PluginTrustConfig::default();
    let (sent, ready) = tokio::sync::oneshot::channel();
    let pending = EarlyLookup::spawn(
        dir.path(),
        &policy,
        release("jiandu").into(),
        move |_, _| async move {
            sent.send(()).unwrap();
            Ok(release("jiandu"))
        },
    );
    ready.await.unwrap();
    policy.revoke_official_publisher("jiandu");
    assert!(discover(Some(pending), release("jiandu").into(), &policy)
        .await
        .is_err());
}

#[tokio::test]
async fn abandoned_cli_cancels_in_flight_discovery() {
    let dir = tempfile::tempdir().unwrap();
    let (sent, started) = tokio::sync::oneshot::channel();
    let (guard, dropped) = tokio::sync::oneshot::channel::<()>();
    let pending = EarlyLookup::spawn(
        dir.path(),
        &PluginTrustConfig::default(),
        release("jiandu").into(),
        move |_, _| async move {
            let _guard = guard;
            sent.send(()).unwrap();
            std::future::pending().await
        },
    );
    started.await.unwrap();
    drop(pending);
    assert!(tokio::time::timeout(Duration::from_secs(5), dropped)
        .await
        .expect("detached npm lookup after failed startup")
        .is_err());
}

async fn assert_skips_early_lookup(home: &Path) {
    let pending = EarlyLookup::spawn(
        home,
        &PluginTrustConfig::default(),
        release("jiandu").into(),
        |_, _| async { panic!("unexpected discovery for an ineligible plugin") },
    );
    assert!(pending.task.await.unwrap().is_none());
}

#[tokio::test]
async fn removal_and_invalid_registry_prevent_early_discovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("plugins/installed.json");
    let mut registry = InstalledPlugins::default();
    registry
        .removed_official
        .insert("jiandu".into(), "1.0.0".into());
    registry.save(&path).await.unwrap();
    assert_skips_early_lookup(dir.path()).await;
    tokio::fs::write(path, b"invalid").await.unwrap();
    assert_skips_early_lookup(dir.path()).await;
}

#[actix_web::test]
async fn headless_waits_for_first_install_but_not_a_siblings_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let source = dir.path().join("connector");
    tokio::fs::create_dir_all(&source).await.unwrap();
    tokio::fs::write(
        source.join("plugin.json"),
        r#"{"id":"jiandu","name":"jiandu","version":"1.0.0","provides":{}}"#,
    )
    .await
    .unwrap();
    release("jiandu")
        .ensure(&state, PluginSourceInput::LocalDir(source))
        .await
        .unwrap();

    assert_skips_early_lookup(&state.app_data_dir).await;
    let ready = TaskTracker::new();
    let jiandu = ready.token();
    let nova = ready.token();
    ready.close();
    let (refresh_started, refresh) = tokio::sync::oneshot::channel();
    let (install_started, install) = tokio::sync::oneshot::channel();
    let (finish, pending) = tokio::sync::oneshot::channel();
    let host = state.clone();
    *state.boot_reconcile_services_handle.lock().await = Some(tokio::spawn(async move {
        tokio::join!(
            reconcile(
                &host,
                Some(release("jiandu").into()),
                Some(jiandu),
                async move |_, _| {
                    refresh_started.send(()).unwrap();
                    std::future::pending().await
                }
            ),
            reconcile(
                &host,
                Some(release("nova").into()),
                Some(nova),
                async move |_, _| {
                    install_started.send(()).unwrap();
                    pending.await.unwrap();
                    Err(PluginError::Npm("fixture unavailable".into()))
                }
            ),
        );
    }));

    let limit = Duration::from_secs(5);
    tokio::time::timeout(limit, async {
        refresh.await.unwrap();
        install.await.unwrap();
        assert_eq!(ready.len(), 1, "only the first install gates dispatch");
        finish.send(()).unwrap();
        ready.wait().await;
    })
    .await
    .expect("npm refresh blocked the first turn");
    assert!(!state
        .boot_reconcile_services_handle
        .lock()
        .await
        .as_ref()
        .unwrap()
        .is_finished());
    tokio::time::timeout(limit, state.shutdown())
        .await
        .expect("shutdown must cancel a pending refresh");
    assert!(state.boot_reconcile_services_handle.lock().await.is_none());
}

#[actix_web::test]
async fn bounded_wait_preserves_the_boot_task_for_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let (finish, pending) = tokio::sync::oneshot::channel();
    *state.boot_reconcile_services_handle.lock().await = Some(tokio::spawn(async move {
        let _ = pending.await;
    }));
    assert!(tokio::time::timeout(
        Duration::from_millis(5),
        state.wait_for_boot_reconcile_services()
    )
    .await
    .is_err());
    assert!(state.boot_reconcile_services_handle.lock().await.is_some());
    finish.send(()).unwrap();
    state.shutdown().await;
    assert!(state.boot_reconcile_services_handle.lock().await.is_none());
}

#[actix_web::test]
async fn revoked_nova_publisher_at_mcp_commit_rolls_back_the_bundle_and_journal() {
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let plugins = state.app_data_dir.join("plugins");
    let source = dir.path().join("fixture");
    tokio::fs::create_dir_all(&source).await.unwrap();
    tokio::fs::write(
        source.join("plugin.json"),
        serde_json::json!({
            "id":"nova", "name":"Nova fixture", "version":"1.0.0",
            "provides":{"mcp_servers":[{
                "id":"nova", "enabled":false,
                "transport":{"type":"stdio", "command":"never-run"}
            }]}
        })
        .to_string(),
    )
    .await
    .unwrap();
    let release = release("nova");
    let installer = ServerPluginInstaller::for_official(state.clone(), &release);
    let policy = release
        .strict_policy(&state.config.read().await.plugin_trust)
        .unwrap();
    let candidate = prepare_plugin_source(PluginSourceInput::LocalDir(source), &plugins, &policy)
        .await
        .unwrap();
    let guard = installer.begin_mutation().await.unwrap();
    let InstallPlan { disposition, .. } = release
        .plan(&state, &installer, &guard)
        .await
        .unwrap()
        .unwrap();
    // A settings edit takes the config lock independently of plugin operations.
    // Revoke after the last preflight, before the config transaction.
    {
        let _io = state.config_io_lock.lock().await;
        state
            .config
            .write()
            .await
            .plugin_trust
            .revoke_official_publisher("nova");
    }
    let err = candidate
        .install_official(&installer, disposition, "nova", guard)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("official plugin authorization changed"),
        "{err}"
    );
    assert!(!state
        .config
        .read()
        .await
        .mcp
        .servers
        .iter()
        .any(|s| s.id == "nova"));
    assert!(!plugins.join("nova").exists());
    assert!(InstalledPlugins::load(&plugins.join("installed.json"))
        .await
        .unwrap()
        .get_unique("nova")
        .unwrap()
        .is_none());
    state.shutdown().await;
}

/// Run behind a registry-only HTTPS proxy, without a test plugin override.
#[actix_web::test]
#[ignore = "downloads and activates the signed official npm packages"]
async fn live_npm_bootstrap_installs_verified_plugins_and_removes_managed_bundles() {
    use bamboo_plugin::{PluginInstaller, PluginSource};
    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    if let Ok(source) = std::env::var("BAMBOO_TEST_PLUGIN_NPM_SOURCE") {
        let snapshot = state
            .config_facade
            .as_ref()
            .unwrap()
            .registry()
            .tools_skills
            .snapshot();
        let mut candidate = snapshot.data.as_ref().clone();
        candidate.plugin_trust.npm_source = serde_json::from_str(&source).unwrap();
        state
            .put_ordinary_section(
                bamboo_config::SectionId::ToolsSkills,
                snapshot.revision,
                serde_json::to_value(candidate).unwrap(),
            )
            .await
            .unwrap();
    }
    let installer = ServerPluginInstaller::new(state.clone());
    for release in [
        official_jiandu::bootstrap_release(),
        official_nova::bootstrap_release(),
    ]
    .into_iter()
    .flatten()
    {
        let trust = state.config.read().await.plugin_trust.clone();
        let release = official_npm::latest(release, &trust).await.unwrap();
        release.ensure(&state, release.input()).await.unwrap();
        let entry = installer
            .list()
            .await
            .unwrap()
            .into_iter()
            .find(|entry| entry.id == release.id)
            .unwrap();
        assert!(
            matches!(&entry.source, PluginSource::Npm { package, version, bundle: Some(bundle) }
            if package == &bamboo_config::plugin_trust::official_package(release.id, &release.version)
                && version == &release.version && bundle.sha256 == release.sha256 && bundle.registry.is_some())
        );
        eprintln!("verified {:?}", entry.source);
        assert_eq!(
            entry.plugin_dir,
            state.app_data_dir.join("plugins").join(release.id)
        );
        if release.id == "nova" {
            let prompts =
                crate::handlers::agent::prompt_presets::load_stored_presets(&state.app_data_dir)
                    .await
                    .unwrap();
            assert_eq!(entry.registered.preset_ids, ["nova_desktop"]);
            let mut desktop = prompts.iter().filter(|p| p.id == "nova_desktop");
            assert!(desktop
                .next()
                .unwrap()
                .content
                .contains("Plan ahead by label"));
            assert!(desktop.next().is_none());
        }
        if release.id == "jiandu" {
            state
                .memory_store
                .write_session_topic("npm", "test", "round trip")
                .await
                .unwrap();
            assert_eq!(
                state
                    .memory_store
                    .read_session_topic("npm", "test")
                    .await
                    .unwrap()
                    .unwrap()
                    .trim(),
                "round trip"
            );
        }
        installer.uninstall(release.id).await.unwrap();
        assert!(!entry.plugin_dir.exists());
        reconcile(
            &state,
            Some(release.clone().into()),
            None,
            official_npm::latest,
        )
        .await;
        assert!(!entry.plugin_dir.exists());
        let reinstalled =
            crate::plugin_source::install_server_plugin_from_source_with_event_sink_grants(
                &installer,
                release.input(),
                &state.app_data_dir.join("plugins"),
                &trust,
                InstallDisposition::FailIfInstalled,
                Some(release.id),
                None,
            )
            .await
            .unwrap();
        assert_eq!(reinstalled.version, release.version);
        installer.uninstall(release.id).await.unwrap();
    }
    state.shutdown().await;
}

#[test]
fn source_choice_survives_strict_recheck_and_respects_host_restrictions() {
    use bamboo_config::plugin_trust::NpmSource;
    let target = release("nova");
    for (source, names) in [
        (NpmSource::Auto, vec!["npm", "tencent", "npmmirror"]),
        (NpmSource::Npm, vec!["npm"]),
        (NpmSource::Tencent, vec!["tencent"]),
        (NpmSource::Npmmirror, vec!["npmmirror"]),
        (
            NpmSource::Custom {
                registry: "https://example.org:444/Npm".into(),
            },
            vec!["custom"],
        ),
    ] {
        let mut policy = PluginTrustConfig {
            npm_source: source,
            ..Default::default()
        };
        let scoped = target.strict_policy(&policy).unwrap();
        let scoped = target.strict_policy(&scoped).unwrap();
        assert_eq!(
            scoped
                .npm_routes("nova", "1.0.0")
                .iter()
                .map(|r| r.0)
                .collect::<Vec<_>>(),
            names
        );
        assert!(scoped.npm_routes("jiandu", "1.0.0").is_empty());
        policy.trusted_hosts = vec!["registry.npmjs.org/@bigduu/nova/-/".into()];
        assert_eq!(
            policy.npm_routes("nova", "1.0.0").len(),
            usize::from(names.contains(&"npm"))
        );
    }
}

#[actix_web::test]
async fn removal_survives_bootstrap_until_a_successful_manual_reinstall() {
    use bamboo_plugin::PluginInstaller;
    let dir = tempfile::tempdir().unwrap();
    let state = isolated_state(dir.path()).await;
    let installer = ServerPluginInstaller::new(state.clone());
    let plugins = state.app_data_dir.join("plugins");
    for id in ["nova", "jiandu"] {
        let source = dir.path().join(id);
        tokio::fs::create_dir_all(&source).await.unwrap();
        tokio::fs::write(
            source.join("plugin.json"),
            serde_json::json!({"id":id,"name":id,"version":"1.0.0","provides":{}}).to_string(),
        )
        .await
        .unwrap();
        let input = PluginSourceInput::LocalDir(source);
        let target = release(id);
        target.ensure(&state, input.clone()).await.unwrap();
        installer.uninstall(id).await.unwrap();
        target.ensure(&state, input.clone()).await.unwrap();
        assert!(!plugins.join(id).exists());
        let registry = InstalledPlugins::load(&plugins.join("installed.json"))
            .await
            .unwrap();
        assert_eq!(registry.removed_official.get(id).unwrap(), "1.0.0");
        let prepared = prepare_plugin_source(input, &plugins, &PluginTrustConfig::default())
            .await
            .unwrap();
        prepared
            .install_official(
                &installer,
                InstallDisposition::FailIfInstalled,
                id,
                installer.begin_mutation().await.unwrap(),
            )
            .await
            .unwrap();
        let registry = InstalledPlugins::load(&plugins.join("installed.json"))
            .await
            .unwrap();
        assert!(registry.get_unique(id).unwrap().is_some());
        assert!(!registry.removed_official.contains_key(id));
    }
    state.shutdown().await;
}
